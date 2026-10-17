//! `wsx._core`: ring link ends for Python workers.
//!
//! Every call that touches shared memory runs with the interpreter detached (the GIL released);
//! Python objects are only built or read at the boundary. The module declares itself free-threading
//! safe (`gil_used = false`); the ring passed ThreadSanitizer.

use pyo3::exceptions::{PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};
use wsx_ring::{Consumer, Parts, Producer, PushError};

pyo3::create_exception!(
    _core,
    LinkError,
    PyRuntimeError,
    "The peer violated the ring protocol."
);

fn parts(fds: Vec<i32>, capacity: usize) -> PyResult<Parts> {
    let arr: [i32; 5] = fds.try_into().map_err(|_| {
        PyValueError::new_err("expected exactly 5 file descriptors: shm, data r/w, space r/w")
    })?;
    // SAFETY: the Python caller hands over ownership of five descriptors it just received from
    // the gateway (documented in worker.py); nothing else uses them afterwards.
    Ok(unsafe { Parts::from_raw_fds(arr, capacity) })
}

/// Reading end of a ring.
#[pyclass(module = "wsx._core")]
struct RingConsumer {
    inner: Consumer,
}

#[pymethods]
impl RingConsumer {
    /// Read up to `max` records. Returns `[(kind, flags, conn_id, payload_bytes), ...]`.
    #[pyo3(signature = (max = 256))]
    fn drain<'py>(&mut self, py: Python<'py>, max: usize) -> PyResult<Bound<'py, PyList>> {
        let inner = &mut self.inner;
        let rows = py
            .detach(|| {
                let mut rows: Vec<(u8, u8, u64, Vec<u8>)> = Vec::new();
                inner
                    .drain(max, |f| {
                        rows.push((f.kind, f.flags, f.conn_id, f.payload.to_vec()))
                    })
                    .map(|_| rows)
            })
            .map_err(|e| LinkError::new_err(e.to_string()))?;
        let out = PyList::empty(py);
        for (kind, flags, conn, payload) in rows {
            out.append(PyTuple::new(
                py,
                [
                    kind.into_pyobject(py)?.into_any(),
                    flags.into_pyobject(py)?.into_any(),
                    conn.into_pyobject(py)?.into_any(),
                    PyBytes::new(py, &payload).into_any(),
                ],
            )?)?;
        }
        Ok(out)
    }

    /// Prepare to sleep. True: wait for `fileno()` to be readable, then call `disarm()`.
    /// False: data is already available (or the peer closed); drain instead.
    fn arm(&self) -> bool {
        self.inner.arm()
    }

    fn disarm(&self) {
        self.inner.disarm()
    }

    fn has_data(&self) -> bool {
        self.inner.has_data()
    }

    fn peer_closed(&self) -> bool {
        self.inner.peer_closed()
    }

    /// Descriptor to register with the event loop (`loop.add_reader`).
    fn fileno(&self) -> i32 {
        self.inner.data_fd()
    }
}

/// Writing end of a ring.
#[pyclass(module = "wsx._core")]
struct RingProducer {
    inner: Producer,
}

#[pymethods]
impl RingProducer {
    /// Publish one record. Returns False if the ring is full (wait for space, then retry).
    fn send(&mut self, py: Python<'_>, kind: u8, conn: u64, payload: &[u8]) -> PyResult<bool> {
        let inner = &mut self.inner;
        match py.detach(|| inner.push(kind, conn, payload)) {
            Ok(()) => Ok(true),
            Err(PushError::Full) => Ok(false),
            Err(PushError::TooLarge) => Err(PyValueError::new_err(format!(
                "payload exceeds ring maximum of {} bytes",
                self.inner.max_payload()
            ))),
            Err(PushError::ReservedKind) => {
                Err(PyValueError::new_err("record kind 0xFF is reserved"))
            }
            Err(PushError::Corrupt) => Err(LinkError::new_err("the consumer corrupted the ring")),
        }
    }

    /// Publish records `[(kind, conn, payload), ...]` with a single store. Returns how many fit.
    fn send_many(&mut self, py: Python<'_>, records: Vec<(u8, u64, Vec<u8>)>) -> PyResult<usize> {
        let inner = &mut self.inner;
        py.detach(|| {
            let mut b = inner.batch();
            let mut n = 0;
            for (kind, conn, payload) in &records {
                match b.push(*kind, *conn, payload) {
                    Ok(()) => n += 1,
                    Err(PushError::Full) => break,
                    Err(PushError::Corrupt) => {
                        return Err("the consumer corrupted the ring".to_owned())
                    }
                    Err(e) => return Err(format!("{e:?}")),
                }
            }
            Ok(n)
        })
        .map_err(LinkError::new_err)
    }

    fn max_payload(&self) -> usize {
        self.inner.max_payload()
    }

    /// Prepare to sleep until the consumer frees space. See `RingConsumer.arm`.
    fn arm(&self) -> bool {
        self.inner.arm()
    }

    fn disarm(&self) {
        self.inner.disarm()
    }

    fn peer_closed(&self) -> bool {
        self.inner.peer_closed()
    }

    fn fileno(&self) -> i32 {
        self.inner.space_fd()
    }
}

/// Attach the reading end. `fds` are shm, data-bell read/write, space-bell read/write; ownership
/// of the descriptors moves to the returned object.
#[pyfunction]
fn attach_consumer(fds: Vec<i32>, capacity: usize) -> PyResult<RingConsumer> {
    let inner =
        wsx_ring::consumer(parts(fds, capacity)?).map_err(|e| PyOSError::new_err(e.to_string()))?;
    Ok(RingConsumer { inner })
}

/// Attach the writing end. Same descriptor order as `attach_consumer`.
#[pyfunction]
fn attach_producer(fds: Vec<i32>, capacity: usize) -> PyResult<RingProducer> {
    let inner =
        wsx_ring::producer(parts(fds, capacity)?).map_err(|e| PyOSError::new_err(e.to_string()))?;
    Ok(RingProducer { inner })
}

// Safe without the GIL: every ring end is a single object guarded by PyO3's borrow checking (a second
// thread using the same end raises instead of racing), and the ring itself passed ThreadSanitizer.
#[pymodule(gil_used = false)]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<RingConsumer>()?;
    m.add_class::<RingProducer>()?;
    m.add_function(wrap_pyfunction!(attach_consumer, m)?)?;
    m.add_function(wrap_pyfunction!(attach_producer, m)?)?;
    m.add("LinkError", m.py().get_type::<LinkError>())?;
    Ok(())
}

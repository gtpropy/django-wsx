//! SPSC ring buffer in shared memory.
//!
//! # Memory layout (one `Shm` region)
//!
//! ```text
//! offset  0  magic u64 | version u32 | capacity u32 | closed_prod u32 | closed_cons u32
//! offset 64  head u64 (written by producer)  | prod_sleeping u32 (written by producer)
//! offset128  tail u64 (written by consumer)  | cons_sleeping u32 (written by consumer)
//! offset256  data[capacity]   (capacity is a power of two)
//! ```
//!
//! Head and tail are free-running byte counters, never wrapped; the position
//! in `data` is `counter & (capacity - 1)`. Each counter sits on its own cache
//! line to avoid false sharing.
//!
//! # Records
//!
//! ```text
//! u32 len | u8 kind | u8 flags | u16 reserved(0) | u64 conn_id | payload | pad to 16
//! ```
//!
//! Records are 16-byte aligned and never straddle the end of `data`: if one
//! does not fit, a `KIND_PAD` record fills the tail of the buffer and the real
//! record starts at offset 0. Payloads are therefore always contiguous slices
//! (zero-copy decode on the consumer side).
//!
//! # Protocol
//!
//! * The producer writes records, then publishes them with one `Release`
//!   store of `head`. A reader can never observe a half-written record.
//! * The consumer reads up to `head` (`Acquire`), then frees space with one
//!   `Release` store of `tail`.
//! * Wake-ups use a Dekker-style handshake: the sleeper sets its `sleeping`
//!   flag, issues a `SeqCst` fence and re-checks the ring before blocking; the
//!   waker publishes, issues a `SeqCst` fence and rings the doorbell only if
//!   the flag is set. This rules out lost wake-ups without a syscall on the
//!   hot path.
//!
//! # Trust
//!
//! The peer may be buggy or hostile. Everything read from shared memory is
//! validated: each record header is copied once into a local (no double
//! fetch), lengths and offsets are bounds-checked, and the counters are
//! checked against the capacity. Violations surface as [`Corrupt`] /
//! [`PushError::Corrupt`] and the ring must be torn down.

use std::io;
use std::os::fd::OwnedFd;
use std::ptr;
use std::sync::atomic::{fence, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::doorbell::Doorbell;
use crate::shm::Shm;

/// Record alignment in bytes.
pub const ALIGN: usize = 16;
/// Record header size in bytes.
pub const REC_HDR: usize = 16;
/// Reserved record kind used for end-of-buffer padding. User kinds are `0..=0xFE`.
pub const KIND_PAD: u8 = 0xFF;

const DATA_OFF: usize = 256;
const MAGIC: u64 = 0x5753_5852_494e_4701;
const VERSION: u32 = 1;

const OFF_MAGIC: usize = 0;
const OFF_VERSION: usize = 8;
const OFF_CAP: usize = 12;
const OFF_CLOSED_PROD: usize = 16;
const OFF_CLOSED_CONS: usize = 20;
const OFF_HEAD: usize = 64;
const OFF_PROD_SLEEP: usize = 72;
const OFF_TAIL: usize = 128;
const OFF_CONS_SLEEP: usize = 136;

#[inline]
const fn align_up(n: usize) -> usize {
    (n + ALIGN - 1) & !(ALIGN - 1)
}

struct Shared {
    shm: Shm,
    cap: usize,
    mask: u64,
    data_bell: Doorbell,  // producer -> consumer: data available
    space_bell: Doorbell, // consumer -> producer: space available
}

impl Shared {
    #[inline]
    fn base(&self) -> *mut u8 {
        self.shm.as_ptr()
    }
    #[inline]
    fn data(&self) -> *mut u8 {
        // SAFETY: DATA_OFF is within the mapping (size = DATA_OFF + cap, page rounded).
        unsafe { self.base().add(DATA_OFF) }
    }
    #[inline]
    fn a64(&self, off: usize) -> &AtomicU64 {
        // SAFETY: off is a fixed 8-aligned offset inside the mapping header.
        unsafe { &*self.base().add(off).cast::<AtomicU64>() }
    }
    #[inline]
    fn a32(&self, off: usize) -> &AtomicU32 {
        // SAFETY: off is a fixed 4-aligned offset inside the mapping header.
        unsafe { &*self.base().add(off).cast::<AtomicU32>() }
    }
    #[inline]
    fn head(&self) -> &AtomicU64 {
        self.a64(OFF_HEAD)
    }
    #[inline]
    fn tail(&self) -> &AtomicU64 {
        self.a64(OFF_TAIL)
    }
    #[inline]
    fn prod_sleep(&self) -> &AtomicU32 {
        self.a32(OFF_PROD_SLEEP)
    }
    #[inline]
    fn cons_sleep(&self) -> &AtomicU32 {
        self.a32(OFF_CONS_SLEEP)
    }
    #[inline]
    fn closed_prod(&self) -> &AtomicU32 {
        self.a32(OFF_CLOSED_PROD)
    }
    #[inline]
    fn closed_cons(&self) -> &AtomicU32 {
        self.a32(OFF_CLOSED_CONS)
    }
    /// Largest payload accepted. Keeps any single record far below capacity.
    #[inline]
    fn max_payload(&self) -> usize {
        self.cap / 4
    }
}

/// Everything needed to attach to a ring from another process: the shared region and both
/// doorbell pipes. Send the fds (see [`crate::fdpass`]) and rebuild with [`Parts::from_fds`].
pub struct Parts {
    pub capacity: usize,
    pub shm: OwnedFd,
    pub data_bell: (OwnedFd, OwnedFd),
    pub space_bell: (OwnedFd, OwnedFd),
}

impl Parts {
    /// Allocate and initialise a new ring.
    pub fn create(capacity: usize) -> io::Result<Parts> {
        if !capacity.is_power_of_two() || capacity < 1024 || capacity > (u32::MAX as usize) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "capacity must be a power of two between 1 KiB and 4 GiB",
            ));
        }
        let shm = Shm::create(DATA_OFF + capacity)?;
        // SAFETY: the mapping is at least DATA_OFF bytes and nobody else has it yet.
        unsafe {
            let b = shm.as_ptr();
            b.add(OFF_MAGIC).cast::<u64>().write(MAGIC);
            b.add(OFF_VERSION).cast::<u32>().write(VERSION);
            b.add(OFF_CAP).cast::<u32>().write(capacity as u32);
        }
        let fd = shm.fd().try_clone_to_owned()?;
        let (d, sp) = (Doorbell::new()?, Doorbell::new()?);
        Ok(Parts {
            capacity,
            shm: fd,
            data_bell: d.try_clone_ends()?,
            space_bell: sp.try_clone_ends()?,
        })
    }

    /// Duplicate every descriptor (to hand one copy to a peer process).
    pub fn try_clone(&self) -> io::Result<Parts> {
        Ok(Parts {
            capacity: self.capacity,
            shm: self.shm.try_clone()?,
            data_bell: (self.data_bell.0.try_clone()?, self.data_bell.1.try_clone()?),
            space_bell: (
                self.space_bell.0.try_clone()?,
                self.space_bell.1.try_clone()?,
            ),
        })
    }

    /// The five descriptors in wire order: shm, data r/w, space r/w.
    pub fn into_fds(self) -> [OwnedFd; 5] {
        [
            self.shm,
            self.data_bell.0,
            self.data_bell.1,
            self.space_bell.0,
            self.space_bell.1,
        ]
    }

    /// Adopt raw descriptors (e.g. received by Python's `socket.recv_fds`).
    ///
    /// # Safety
    /// Each fd must be open, owned by the caller, and not used or closed elsewhere afterwards.
    pub unsafe fn from_raw_fds(fds: [std::os::fd::RawFd; 5], capacity: usize) -> Parts {
        use std::os::fd::FromRawFd;
        // SAFETY: forwarded from this function's contract.
        let owned = fds.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
        Parts::from_fds(owned, capacity)
    }

    pub fn from_fds(fds: [OwnedFd; 5], capacity: usize) -> Parts {
        let [shm, dr, dw, sr, sw] = fds;
        Parts {
            capacity,
            shm,
            data_bell: (dr, dw),
            space_bell: (sr, sw),
        }
    }
}

fn attach(parts: Parts) -> io::Result<Arc<Shared>> {
    let cap = parts.capacity;
    if !cap.is_power_of_two() || cap < 1024 || cap > (u32::MAX as usize) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "bad ring capacity",
        ));
    }
    let shm = Shm::from_fd(parts.shm, DATA_OFF + cap)?;
    // SAFETY: from_fd verified the region is at least DATA_OFF + cap bytes.
    let (magic, version, hdr_cap) = unsafe {
        let b = shm.as_ptr();
        (
            b.add(OFF_MAGIC).cast::<u64>().read(),
            b.add(OFF_VERSION).cast::<u32>().read(),
            b.add(OFF_CAP).cast::<u32>().read(),
        )
    };
    if magic != MAGIC || version != VERSION || hdr_cap as usize != cap {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a wsx ring (bad header)",
        ));
    }
    Ok(Arc::new(Shared {
        shm,
        cap,
        mask: (cap as u64) - 1,
        data_bell: Doorbell::from_fds(parts.data_bell.0, parts.data_bell.1)?,
        space_bell: Doorbell::from_fds(parts.space_bell.0, parts.space_bell.1)?,
    }))
}

/// Attach the writing end.
pub fn producer(parts: Parts) -> io::Result<Producer> {
    let s = attach(parts)?;
    let (head, tail) = (
        s.head().load(Ordering::Acquire),
        s.tail().load(Ordering::Acquire),
    );
    Ok(Producer {
        s,
        head,
        cached_tail: tail,
    })
}

/// Attach the reading end.
pub fn consumer(parts: Parts) -> io::Result<Consumer> {
    let s = attach(parts)?;
    let tail = s.tail().load(Ordering::Acquire);
    Ok(Consumer { s, tail })
}

/// Create a ring of `capacity` bytes (power of two, at least 1 KiB) with both ends in this process.
pub fn channel(capacity: usize) -> io::Result<(Producer, Consumer)> {
    let parts = Parts::create(capacity)?;
    let other = parts.try_clone()?;
    Ok((producer(parts)?, consumer(other)?))
}

/// Why a push failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushError {
    /// Not enough free space right now. Retry after the consumer drains.
    Full,
    /// Payload exceeds the ring's maximum payload size.
    TooLarge,
    /// `kind` equals the reserved padding kind.
    ReservedKind,
    /// The consumer's counters are inconsistent. The ring is unusable.
    Corrupt,
}

/// The reader found invalid data in the ring. The ring is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Corrupt(pub &'static str);

impl std::fmt::Display for Corrupt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "corrupt ring: {}", self.0)
    }
}
impl std::error::Error for Corrupt {}

/// Writing end. Not `Clone`: exactly one producer exists.
pub struct Producer {
    s: Arc<Shared>,
    head: u64,
    cached_tail: u64,
}

/// Reading end. Not `Clone`: exactly one consumer exists.
pub struct Consumer {
    s: Arc<Shared>,
    tail: u64,
}

/// One record as seen by the consumer. Borrowed from shared memory and valid
/// only inside the `drain` callback.
#[derive(Debug, Clone, Copy)]
pub struct Frame<'a> {
    /// Application-defined record type (`0..=0xFE`).
    pub kind: u8,
    /// Application-defined flags.
    pub flags: u8,
    /// Connection id this record belongs to.
    pub conn_id: u64,
    /// Contiguous payload bytes.
    pub payload: &'a [u8],
}

#[inline]
unsafe fn write_hdr(p: *mut u8, len: u32, kind: u8, flags: u8, conn: u64) {
    let mut h = [0u8; REC_HDR];
    h[0..4].copy_from_slice(&len.to_ne_bytes());
    h[4] = kind;
    h[5] = flags;
    h[8..16].copy_from_slice(&conn.to_ne_bytes());
    // SAFETY: caller guarantees p..p+16 is inside the data region and owned by the producer.
    unsafe { ptr::copy_nonoverlapping(h.as_ptr(), p, REC_HDR) };
}

impl Producer {
    /// Largest payload this ring accepts.
    pub fn max_payload(&self) -> usize {
        self.s.max_payload()
    }

    /// Ring capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.s.cap
    }

    /// True once the consumer has been dropped.
    pub fn peer_closed(&self) -> bool {
        self.s.closed_cons().load(Ordering::Acquire) != 0
    }

    /// Read end of the "space available" doorbell, for event-loop registration.
    pub fn space_fd(&self) -> std::os::fd::RawFd {
        self.s.space_bell.read_fd()
    }

    /// A duplicate of the "space available" read end that an event loop may own.
    pub fn space_fd_dup(&self) -> io::Result<OwnedFd> {
        self.s.space_bell.try_clone_ends().map(|(r, _)| r)
    }

    /// Start a batch. Records pushed through it become visible together on commit/drop.
    pub fn batch(&mut self) -> Batch<'_> {
        let head = self.head;
        Batch {
            p: self,
            head,
            dirty: false,
        }
    }

    /// Push a single record and publish it immediately.
    pub fn push(&mut self, kind: u8, conn_id: u64, payload: &[u8]) -> Result<(), PushError> {
        let mut b = self.batch();
        b.push(kind, conn_id, payload)?;
        b.commit();
        Ok(())
    }

    /// Prepare to sleep until the consumer frees space (for event-loop integration).
    ///
    /// Returns `true` if armed: wait for [`Producer::space_fd`] to become readable, then call
    /// [`Producer::disarm`]. Returns `false` if space may already be available (or the peer is
    /// gone): do not sleep, retry the push.
    pub fn arm(&self) -> bool {
        let s = &*self.s;
        s.prod_sleep().store(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if s.tail().load(Ordering::Acquire) != self.cached_tail || self.peer_closed() {
            s.prod_sleep().store(0, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// Undo [`Producer::arm`] after waking and discard pending wake bytes.
    pub fn disarm(&self) {
        self.s.prod_sleep().store(0, Ordering::SeqCst);
        self.s.space_bell.drain();
    }

    /// Wait until the consumer frees space (or `timeout`). Returns true if space may be available.
    pub fn wait_space(&self, spin: u32, timeout: Option<Duration>) -> io::Result<bool> {
        let s = &*self.s;
        let changed = || s.tail().load(Ordering::Acquire) != self.cached_tail;
        for _ in 0..spin {
            if changed() {
                return Ok(true);
            }
            std::hint::spin_loop();
        }
        if changed() {
            return Ok(true);
        }
        if self.peer_closed() {
            return Ok(false);
        }
        s.prod_sleep().store(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if changed() || self.peer_closed() {
            s.prod_sleep().store(0, Ordering::Relaxed);
            return Ok(changed());
        }
        s.space_bell.wait(timeout)?;
        s.prod_sleep().store(0, Ordering::SeqCst);
        Ok(changed())
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.s.closed_prod().store(1, Ordering::Release);
        self.s.data_bell.ring();
    }
}

/// A group of records published with a single store.
pub struct Batch<'a> {
    p: &'a mut Producer,
    head: u64,
    dirty: bool,
}

impl Batch<'_> {
    /// Append one record to the batch (not visible to the consumer until commit).
    pub fn push(&mut self, kind: u8, conn_id: u64, payload: &[u8]) -> Result<(), PushError> {
        if kind == KIND_PAD {
            return Err(PushError::ReservedKind);
        }
        let s = &*self.p.s;
        if payload.len() > s.max_payload() {
            return Err(PushError::TooLarge);
        }
        let cap = s.cap as u64;
        let total = REC_HDR + align_up(payload.len());
        let pos = (self.head & s.mask) as usize;
        let rem = s.cap - pos;
        // If the record does not fit before the end, a pad record eats the rest.
        let need = if rem >= total { total } else { rem + total } as u64;

        if cap.wrapping_sub(self.head.wrapping_sub(self.p.cached_tail)) < need {
            let t = s.tail().load(Ordering::Acquire);
            let used = self.head.wrapping_sub(t);
            if used > cap {
                return Err(PushError::Corrupt);
            }
            self.p.cached_tail = t;
            if cap - used < need {
                return Err(PushError::Full);
            }
        }

        // SAFETY: the free-space check above proves [head, head+need) is not
        // readable by the consumer, and all offsets stay within `data`.
        unsafe {
            let data = s.data();
            let mut at = pos;
            if rem < total {
                write_hdr(data.add(pos), (rem - REC_HDR) as u32, KIND_PAD, 0, 0);
                at = 0;
            }
            write_hdr(data.add(at), payload.len() as u32, kind, 0, conn_id);
            ptr::copy_nonoverlapping(payload.as_ptr(), data.add(at + REC_HDR), payload.len());
        }
        self.head += need;
        self.dirty = true;
        Ok(())
    }

    /// Publish everything pushed so far and wake the consumer if it is parked.
    pub fn commit(&mut self) {
        if !self.dirty {
            return;
        }
        let s = &*self.p.s;
        s.head().store(self.head, Ordering::Release);
        self.p.head = self.head;
        self.dirty = false;
        fence(Ordering::SeqCst);
        if s.cons_sleep().load(Ordering::Relaxed) != 0
            && s.cons_sleep().swap(0, Ordering::Relaxed) != 0
        {
            s.data_bell.ring();
        }
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.commit();
    }
}

impl Consumer {
    /// Ring capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.s.cap
    }

    /// True once the producer has been dropped.
    pub fn peer_closed(&self) -> bool {
        self.s.closed_prod().load(Ordering::Acquire) != 0
    }

    /// Read end of the "data available" doorbell, for event-loop registration.
    pub fn data_fd(&self) -> std::os::fd::RawFd {
        self.s.data_bell.read_fd()
    }

    /// A duplicate of the "data available" read end that an event loop may own.
    pub fn data_fd_dup(&self) -> io::Result<OwnedFd> {
        self.s.data_bell.try_clone_ends().map(|(r, _)| r)
    }

    /// True if at least one published record is waiting.
    pub fn has_data(&self) -> bool {
        self.s.head().load(Ordering::Acquire) != self.tail
    }

    /// Process up to `max` records, then free their space with one store.
    ///
    /// Frames borrow shared memory and must not escape the callback.
    pub fn drain<F>(&mut self, max: usize, mut f: F) -> Result<usize, Corrupt>
    where
        F: FnMut(Frame<'_>),
    {
        let s = &*self.s;
        let cap = s.cap as u64;
        let head = s.head().load(Ordering::Acquire);
        let mut tail = self.tail;
        let mut n = 0usize;
        let mut err = None;

        while tail != head && n < max {
            let avail = head.wrapping_sub(tail);
            if avail > cap {
                err = Some(Corrupt("head/tail out of range"));
                break;
            }
            if avail < REC_HDR as u64 {
                err = Some(Corrupt("truncated header"));
                break;
            }
            let pos = (tail & s.mask) as usize;
            let mut h = [0u8; REC_HDR];
            // SAFETY: pos + 16 <= cap because pos is 16-aligned and < cap.
            unsafe { ptr::copy_nonoverlapping(s.data().add(pos), h.as_mut_ptr(), REC_HDR) };
            let len = u32::from_ne_bytes([h[0], h[1], h[2], h[3]]) as usize;
            let kind = h[4];
            let flags = h[5];
            let conn_id =
                u64::from_ne_bytes([h[8], h[9], h[10], h[11], h[12], h[13], h[14], h[15]]);
            if h[6] != 0 || h[7] != 0 {
                err = Some(Corrupt("reserved bytes set"));
                break;
            }

            if kind == KIND_PAD {
                let step = REC_HDR + len;
                if len % ALIGN != 0 || step as u64 > avail || pos + step != s.cap {
                    err = Some(Corrupt("bad pad record"));
                    break;
                }
                tail += step as u64;
                continue;
            }

            if len > s.max_payload() {
                err = Some(Corrupt("payload too large"));
                break;
            }
            let step = REC_HDR + align_up(len);
            if step as u64 > avail || pos + step > s.cap {
                err = Some(Corrupt("record overruns published data"));
                break;
            }
            // SAFETY: bounds validated above; the producer cannot touch these
            // bytes until we advance `tail`.
            let payload = unsafe { std::slice::from_raw_parts(s.data().add(pos + REC_HDR), len) };
            f(Frame {
                kind,
                flags,
                conn_id,
                payload,
            });
            tail += step as u64;
            n += 1;
        }

        if tail != self.tail {
            self.tail = tail;
            s.tail().store(tail, Ordering::Release);
            fence(Ordering::SeqCst);
            if s.prod_sleep().load(Ordering::Relaxed) != 0
                && s.prod_sleep().swap(0, Ordering::Relaxed) != 0
            {
                s.space_bell.ring();
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(n),
        }
    }

    /// Prepare to sleep until data arrives (for event-loop integration).
    ///
    /// Returns `true` if armed: wait for [`Consumer::data_fd`] to become readable, then call
    /// [`Consumer::disarm`]. Returns `false` if data is already available (or the peer closed):
    /// do not sleep, drain instead.
    pub fn arm(&self) -> bool {
        let s = &*self.s;
        s.cons_sleep().store(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if self.has_data() || self.peer_closed() {
            s.cons_sleep().store(0, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// Undo [`Consumer::arm`] after waking and discard pending wake bytes.
    pub fn disarm(&self) {
        self.s.cons_sleep().store(0, Ordering::SeqCst);
        self.s.data_bell.drain();
    }

    /// Wait for data. Spins `spin` iterations, then parks on the doorbell.
    /// Returns true if data is available; false on timeout, peer close, or a
    /// spurious wake (callers should loop).
    pub fn wait(&self, spin: u32, timeout: Option<Duration>) -> io::Result<bool> {
        let s = &*self.s;
        for _ in 0..spin {
            if self.has_data() {
                return Ok(true);
            }
            std::hint::spin_loop();
        }
        if self.has_data() {
            return Ok(true);
        }
        if self.peer_closed() {
            return Ok(false);
        }
        s.cons_sleep().store(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if self.has_data() || self.peer_closed() {
            s.cons_sleep().store(0, Ordering::Relaxed);
            return Ok(self.has_data());
        }
        s.data_bell.wait(timeout)?;
        s.cons_sleep().store(0, Ordering::SeqCst);
        Ok(self.has_data())
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.s.closed_cons().store(1, Ordering::Release);
        self.s.space_bell.ring();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn collect(c: &mut Consumer) -> Vec<(u8, u64, Vec<u8>)> {
        let mut out = Vec::new();
        c.drain(usize::MAX, |f| {
            out.push((f.kind, f.conn_id, f.payload.to_vec()))
        })
        .unwrap();
        out
    }

    #[test]
    fn roundtrip() {
        let (mut p, mut c) = channel(4096).unwrap();
        p.push(1, 42, b"hello").unwrap();
        p.push(2, 43, b"").unwrap();
        let got = collect(&mut c);
        assert_eq!(got, vec![(1, 42, b"hello".to_vec()), (2, 43, vec![])]);
        assert!(!c.has_data());
    }

    #[test]
    fn batch_is_invisible_until_commit() {
        let (mut p, mut c) = channel(4096).unwrap();
        let mut b = p.batch();
        b.push(1, 1, b"a").unwrap();
        b.push(1, 2, b"b").unwrap();
        assert!(!c.has_data());
        b.commit();
        drop(b);
        assert_eq!(collect(&mut c).len(), 2);
    }

    #[test]
    fn full_then_space_after_drain() {
        let (mut p, mut c) = channel(1024).unwrap();
        let payload = [9u8; 200];
        let mut pushed = 0;
        loop {
            match p.push(1, pushed, &payload) {
                Ok(()) => pushed += 1,
                Err(PushError::Full) => break,
                Err(e) => panic!("{e:?}"),
            }
        }
        assert!(pushed >= 3);
        assert_eq!(collect(&mut c).len() as u64, pushed);
        p.push(1, 99, &payload).unwrap();
    }

    #[test]
    fn wraparound_keeps_payloads_contiguous() {
        let (mut p, mut c) = channel(1024).unwrap();
        let mut seq = 0u64;
        for round in 0..2000usize {
            let len = (round * 37) % 250;
            let payload: Vec<u8> = (0..len).map(|i| (i as u64 + seq) as u8).collect();
            p.push(1, seq, &payload).unwrap();
            let got = collect(&mut c);
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].1, seq);
            assert_eq!(got[0].2, payload);
            seq += 1;
        }
    }

    #[test]
    fn rejects_oversized_and_reserved() {
        let (mut p, _c) = channel(1024).unwrap();
        assert_eq!(
            p.push(1, 0, &vec![0u8; 1024 / 4 + 1]),
            Err(PushError::TooLarge)
        );
        assert_eq!(p.push(KIND_PAD, 0, b""), Err(PushError::ReservedKind));
    }

    #[test]
    fn rejects_bad_capacity() {
        assert!(channel(1000).is_err());
        assert!(channel(512).is_err());
    }

    #[test]
    fn corrupt_length_is_detected_not_trusted() {
        let (mut p, mut c) = channel(1024).unwrap();
        p.push(1, 1, b"ok").unwrap();
        // Hostile producer: rewrite the length to something huge.
        unsafe { p.s.data().cast::<u32>().write(0xFFFF_FFF0) };
        assert!(c.drain(usize::MAX, |_| panic!("must not deliver")).is_err());
    }

    #[test]
    fn corrupt_head_beyond_capacity_is_detected() {
        let (p, mut c) = channel(1024).unwrap();
        p.s.head().store(10_000, Ordering::Release);
        assert_eq!(
            c.drain(usize::MAX, |_| {}),
            Err(Corrupt("head/tail out of range"))
        );
    }

    #[test]
    fn corrupt_tail_is_detected_by_producer() {
        let (mut p, c) = channel(1024).unwrap();
        c.s.tail().store(5_000, Ordering::Release);
        let big = [0u8; 200];
        let mut saw = false;
        for _ in 0..10 {
            if p.push(1, 0, &big) == Err(PushError::Corrupt) {
                saw = true;
                break;
            }
        }
        assert!(saw);
    }

    #[test]
    fn wait_times_out_then_wakes() {
        let (mut p, mut c) = channel(4096).unwrap();
        assert!(!c.wait(0, Some(Duration::from_millis(20))).unwrap());
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            p.push(1, 7, b"wake").unwrap();
            p
        });
        let mut got = false;
        for _ in 0..50 {
            if c.wait(0, Some(Duration::from_millis(100))).unwrap() {
                got = true;
                break;
            }
        }
        assert!(got);
        assert_eq!(collect(&mut c)[0].1, 7);
        drop(t.join().unwrap());
        assert!(c.peer_closed());
    }

    #[test]
    fn producer_waits_for_space() {
        let (mut p, mut c) = channel(1024).unwrap();
        let payload = [1u8; 200];
        while p.push(1, 0, &payload).is_ok() {}
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            collect(&mut c).len()
        });
        assert!(p.wait_space(0, Some(Duration::from_secs(2))).unwrap());
        p.push(1, 0, &payload).unwrap();
        assert!(t.join().unwrap() >= 3);
    }

    #[test]
    fn concurrent_stress_preserves_order_and_content() {
        const N: u64 = 300_000;
        let (mut p, mut c) = channel(1 << 16).unwrap();
        let prod = thread::spawn(move || {
            let mut buf = Vec::new();
            let mut i = 0u64;
            while i < N {
                let mut b = p.batch();
                let mut k = 0;
                while k < 16 && i < N {
                    buf.clear();
                    let len = (i % 97) as usize;
                    buf.extend((0..len).map(|j| (i as usize + j) as u8));
                    match b.push(1, i, &buf) {
                        Ok(()) => {
                            i += 1;
                            k += 1;
                        }
                        Err(PushError::Full) => break,
                        Err(e) => panic!("{e:?}"),
                    }
                }
                drop(b);
                if k == 0 {
                    p.wait_space(100, Some(Duration::from_millis(5))).unwrap();
                }
            }
        });
        let mut next = 0u64;
        while next < N {
            c.wait(100, Some(Duration::from_millis(5))).unwrap();
            c.drain(usize::MAX, |f| {
                assert_eq!(f.conn_id, next);
                let len = (next % 97) as usize;
                assert_eq!(f.payload.len(), len);
                for (j, b) in f.payload.iter().enumerate() {
                    assert_eq!(*b, (next as usize + j) as u8);
                }
                next += 1;
            })
            .unwrap();
        }
        prod.join().unwrap();
    }
}

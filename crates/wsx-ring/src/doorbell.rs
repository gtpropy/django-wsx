//! Wake-up primitive: a non-blocking pipe.
//!
//! The consumer parks in `poll(2)` on the read end; the producer writes one
//! byte only when the ring's `sleeping` flag says someone is parked. The read
//! fd can be registered with an asyncio loop (`add_reader`) from Python.

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;

/// One direction of wake-ups.
pub struct Doorbell {
    r: OwnedFd,
    w: OwnedFd,
}

fn set_nonblock_cloexec(fd: RawFd) -> io::Result<()> {
    // SAFETY: fd is a valid descriptor owned by the caller.
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        if fl < 0 || libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

impl Doorbell {
    /// Create a new doorbell.
    pub fn new() -> io::Result<Self> {
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: fds has room for two descriptors.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: pipe() returned two fresh descriptors we now own.
        let (r, w) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        set_nonblock_cloexec(r.as_raw_fd())?;
        set_nonblock_cloexec(w.as_raw_fd())?;
        Ok(Self { r, w })
    }

    /// Rebuild from the two ends of a pipe received from another process.
    pub fn from_fds(r: OwnedFd, w: OwnedFd) -> io::Result<Self> {
        set_nonblock_cloexec(r.as_raw_fd())?;
        set_nonblock_cloexec(w.as_raw_fd())?;
        Ok(Self { r, w })
    }

    /// Duplicate both ends.
    pub fn try_clone_ends(&self) -> io::Result<(OwnedFd, OwnedFd)> {
        Ok((self.r.try_clone()?, self.w.try_clone()?))
    }

    /// Wake the waiter. A full pipe already means "wake pending", so errors are ignored.
    pub fn ring(&self) {
        let b = 1u8;
        // SAFETY: writes one byte from a valid stack location.
        unsafe { libc::write(self.w.as_raw_fd(), (&b as *const u8).cast(), 1) };
    }

    /// Block until rung or `timeout` passes. Returns true if a ring was consumed.
    pub fn wait(&self, timeout: Option<Duration>) -> io::Result<bool> {
        let ms = timeout.map_or(-1, |d| d.as_millis().min(i32::MAX as u128) as i32);
        let mut pfd = libc::pollfd {
            fd: self.r.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // SAFETY: pfd is a valid pollfd and nfds is 1.
            let n = unsafe { libc::poll(&mut pfd, 1, ms) };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            if n == 0 {
                return Ok(false);
            }
            self.drain();
            return Ok(true);
        }
    }

    /// Discard pending wake bytes without blocking.
    pub fn drain(&self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: reads into a valid stack buffer of the stated length.
            let n = unsafe { libc::read(self.r.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            // A short read means the pipe is now empty: skip the extra EAGAIN syscall.
            if n < buf.len() as isize {
                break;
            }
        }
    }

    /// Read end, for registering with an event loop.
    pub fn read_fd(&self) -> RawFd {
        self.r.as_raw_fd()
    }
}

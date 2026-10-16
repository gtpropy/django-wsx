//! Anonymous shared memory mapping (memfd on Linux, unlinked shm_open elsewhere).

use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::ptr::NonNull;

/// A `MAP_SHARED` read/write mapping backed by an anonymous file descriptor.
///
/// The fd can be sent to another process (inheritance or `SCM_RIGHTS`) and
/// mapped there with [`Shm::from_fd`]. There is no filesystem name to attack.
pub struct Shm {
    ptr: NonNull<u8>,
    len: usize,
    fd: OwnedFd,
}

// SAFETY: the mapping is plain memory; synchronisation is the ring's job.
unsafe impl Send for Shm {}
unsafe impl Sync for Shm {}

fn page_size() -> usize {
    // SAFETY: sysconf has no preconditions.
    let n = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if n > 0 {
        n as usize
    } else {
        4096
    }
}

fn round_up_page(n: usize) -> usize {
    let p = page_size();
    (n + p - 1) & !(p - 1)
}

#[cfg(target_os = "linux")]
fn create_fd() -> io::Result<OwnedFd> {
    // SAFETY: the name is a valid NUL-terminated string.
    let fd = unsafe { libc::memfd_create(c"wsx-ring".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a fresh, owned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(not(target_os = "linux"))]
fn create_fd() -> io::Result<OwnedFd> {
    use std::ffi::CString;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // macOS limits shm names to 31 bytes, keep it short.
    let name = CString::new(format!("/wsx{}-{}", std::process::id(), n)).unwrap();
    // SAFETY: valid NUL-terminated name; flags/mode are plain integers.
    let fd = unsafe {
        libc::shm_open(
            name.as_ptr(),
            libc::O_CREAT | libc::O_EXCL | libc::O_RDWR,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // Unlink at once: the object lives only as long as the fds/mappings.
    // SAFETY: same valid name as above.
    unsafe { libc::shm_unlink(name.as_ptr()) };
    // SAFETY: fd is a fresh, owned descriptor.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: fd is valid for the duration of the call.
    unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    Ok(owned)
}

impl Shm {
    /// Create a new zero-filled mapping of at least `len` bytes.
    pub fn create(len: usize) -> io::Result<Self> {
        let len = round_up_page(len);
        let fd = create_fd()?;
        // SAFETY: fd is valid; len fits off_t for any sane ring size.
        if unsafe { libc::ftruncate(fd.as_raw_fd(), len as libc::off_t) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Self::map(fd, len)
    }

    /// Map an existing region received from another process.
    pub fn from_fd(fd: OwnedFd, len: usize) -> io::Result<Self> {
        Self::map(fd, round_up_page(len))
    }

    fn map(fd: OwnedFd, len: usize) -> io::Result<Self> {
        // SAFETY: valid fd, non-zero len, kernel picks the address.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let ptr = NonNull::new(p.cast::<u8>())
            .ok_or_else(|| io::Error::other("mmap returned null"))?;
        Ok(Self { ptr, len, fd })
    }

    /// Base address of the mapping (page aligned).
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// Mapping length in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if the mapping is empty (never, kept for API completeness).
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The backing descriptor, for passing to another process.
    pub fn fd(&self) -> BorrowedFd<'_> {
        use std::os::fd::AsFd;
        self.fd.as_fd()
    }
}

impl Drop for Shm {
    fn drop(&mut self) {
        // SAFETY: ptr/len came from a successful mmap and are unmapped once.
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
    }
}

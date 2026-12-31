//! Doorbell integration with the tokio reactor (feature `tokio`).

use std::io;
use std::os::fd::OwnedFd;

use tokio::io::unix::AsyncFd;
use tokio::io::Interest;

/// Waits for a doorbell's read end to become readable without blocking a runtime thread.
///
/// Owns a *duplicate* of the descriptor, so registration can never outlive or close the ring's own.
pub struct AsyncBell {
    inner: AsyncFd<OwnedFd>,
}

impl AsyncBell {
    pub fn new(fd: OwnedFd) -> io::Result<Self> {
        // SAFETY: `OwnedFd` keeps the descriptor open, unchanged, for as long as the AsyncFd lives.
        let inner = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }
            .map_err(|e| e.into_parts().1)?;
        Ok(Self { inner })
    }

    /// Resolves when the bell has been rung (or the peer closed). The caller drains the ring's bell.
    pub async fn wait(&self) -> io::Result<()> {
        let mut guard = self.inner.readable().await?;
        guard.clear_ready();
        Ok(())
    }
}

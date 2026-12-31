use rustix::net::Shutdown;

use crate::io::{AsyncWrite, WaitToken};

use super::{NetError, Shared, socket::Socket};

/// Write half of a TCP/Unix stream that owns the stream together with the other half.
///
/// The underlying file descriptor is closed once both halves are dropped. Dropping only this half
/// doesn't send EOF to the peer, call [`shutdown`](Self::shutdown) for that.
#[must_use]
pub struct OwnedWriteHalf<'s, P: Shared> {
    socket: P::Ptr<Socket<'s>>,
    token: WaitToken,
}

impl<'s, P: Shared> OwnedWriteHalf<'s, P> {
    pub(super) const fn new(socket: P::Ptr<Socket<'s>>, token: WaitToken) -> Self {
        Self { socket, token }
    }

    /// Shuts down the connection (which also impacts the read half).
    ///
    /// The underlying file descriptor stays open until both halves are dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn shutdown(&self, how: Shutdown) -> rustix::io::Result<()> {
        self.socket.shutdown(how)
    }

    /// Waits until the stream is writable.
    ///
    /// The stream may still turn out to be not writable, so [`try_write`](Self::try_write)
    /// can return [`Errno::AGAIN`](rustix::io::Errno::AGAIN) after it.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn writable(&mut self) {
        self.socket.ready(&mut self.token).await;
    }

    /// Writes from a given buffer without waiting, returns the number of written bytes.
    ///
    /// # Errors
    ///
    /// Returns [`Errno::AGAIN`](rustix::io::Errno::AGAIN) if the stream is not writable,
    /// or an error if the syscall fails.
    pub fn try_write(&self, buf: &[u8]) -> rustix::io::Result<usize> {
        self.socket.try_send(buf)
    }
}

impl<P: Shared> AsyncWrite for OwnedWriteHalf<'_, P> {
    type Error = NetError;

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.send(&mut self.token, buf)
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), NetError>> {
        core::future::ready(Ok(()))
    }
}

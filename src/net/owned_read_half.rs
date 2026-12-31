use crate::io::{AsyncRead, WaitToken};

use super::{NetError, Shared, socket::Socket};

/// Read half of a TCP/Unix stream that owns the stream together with the other half.
///
/// The underlying file descriptor is closed once both halves are dropped.
#[must_use]
pub struct OwnedReadHalf<'s, P: Shared> {
    socket: P::Ptr<Socket<'s>>,
    token: WaitToken,
}

impl<'s, P: Shared> OwnedReadHalf<'s, P> {
    pub(super) const fn new(socket: P::Ptr<Socket<'s>>, token: WaitToken) -> Self {
        Self { socket, token }
    }

    /// Waits until the stream is readable.
    ///
    /// The stream may still turn out to be not readable, so [`try_read`](Self::try_read)
    /// can return [`Errno::AGAIN`](rustix::io::Errno::AGAIN) after it.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn readable(&mut self) {
        self.socket.ready(&mut self.token).await;
    }

    /// Reads into a given buffer without waiting, returns the number of read bytes.
    ///
    /// Returns `0` if the stream is closed (or if the buffer is empty).
    ///
    /// # Errors
    ///
    /// Returns [`Errno::AGAIN`](rustix::io::Errno::AGAIN) if the stream is not readable,
    /// or an error if the syscall fails.
    pub fn try_read(&self, buf: &mut [u8]) -> rustix::io::Result<usize> {
        self.socket.try_recv(buf)
    }
}

impl<P: Shared> AsyncRead for OwnedReadHalf<'_, P> {
    type Error = NetError;

    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.recv(&mut self.token, buf)
    }
}

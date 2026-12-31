use rustix::net::{Shutdown, SocketAddrUnix};

use crate::{
    context::Context,
    io::{AsyncRead, AsyncWrite, WaitToken},
    selector::Direction,
};

use super::{
    BorrowedReadHalf, BorrowedWriteHalf, NetError, OwnedReadHalf, OwnedWriteHalf, Shared,
    socket::Socket,
};

/// A Unix stream.
#[must_use]
pub struct UnixStream<'s> {
    socket: Socket<'s>,
    read: WaitToken,
    write: WaitToken,
}

impl<'s> UnixStream<'s> {
    pub(super) const fn new(socket: Socket<'s>) -> Self {
        Self {
            socket,
            read: WaitToken::new(Direction::Read),
            write: WaitToken::new(Direction::Write),
        }
    }

    /// Connects to a given address.
    ///
    /// Doesn't retry if the backlog of the listener is full, returns
    /// [`Errno::AGAIN`](rustix::io::Errno::AGAIN) on Linux or
    /// [`Errno::CONNREFUSED`](rustix::io::Errno::CONNREFUSED) on macOS then.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails or if all [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds) fd slots
    /// are taken.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn connect<E: 'static, const TASK_SIZE: usize>(
        ctx: &Context<'s, E, TASK_SIZE>,
        addr: &SocketAddrUnix,
    ) -> Result<Self, NetError> {
        let socket = Socket::connect_stream(&ctx.resources.io_waiters, ctx.selector, addr).await?;
        Ok(Self::new(socket))
    }

    /// Shuts down the connection (which also impacts potentially existing read/write halves).
    ///
    /// The underlying file descriptor stays open until this value is dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn shutdown(&self, how: Shutdown) -> rustix::io::Result<()> {
        self.socket.shutdown(how)
    }

    /// Returns local address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn local_addr(&self) -> rustix::io::Result<SocketAddrUnix> {
        self.socket.local_addr()
    }

    /// Returns peer address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn peer_addr(&self) -> rustix::io::Result<SocketAddrUnix> {
        self.socket
            .peer_addr()?
            .map_or_else(|| SocketAddrUnix::new(""), TryInto::try_into)
    }

    /// Splits the [`UnixStream`] into two halves: reader and writer.
    pub const fn split(&mut self) -> (BorrowedReadHalf<'_, 's>, BorrowedWriteHalf<'_, 's>) {
        (
            BorrowedReadHalf::new(&self.socket, &mut self.read),
            BorrowedWriteHalf::new(&self.socket, &mut self.write),
        )
    }

    /// Splits the [`UnixStream`] into two halves that own it together: reader and writer.
    ///
    /// Unlike the halves returned by [`split`](Self::split), they can be moved into different
    /// tasks. `P` decides how the stream is shared between them.
    pub fn into_split<P: Shared>(self) -> (OwnedReadHalf<'s, P>, OwnedWriteHalf<'s, P>) {
        let socket = P::new(self.socket);
        (
            OwnedReadHalf::new(socket.clone(), self.read),
            OwnedWriteHalf::new(socket, self.write),
        )
    }
}

impl AsyncRead for UnixStream<'_> {
    type Error = NetError;

    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.recv(&mut self.read, buf)
    }
}

impl AsyncWrite for UnixStream<'_> {
    type Error = NetError;

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.send(&mut self.write, buf)
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), NetError>> {
        core::future::ready(Ok(()))
    }
}

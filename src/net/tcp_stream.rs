use core::{net::SocketAddr, time::Duration};

use rustix::{io::Errno, net::Shutdown};

use crate::{
    context::Context,
    io::{AsyncRead, AsyncWrite, WaitToken},
    selector::Direction,
};

use super::{
    BorrowedReadHalf, BorrowedWriteHalf, NetError, OwnedReadHalf, OwnedWriteHalf, Shared,
    socket::Socket,
};

/// A TCP stream.
#[must_use]
pub struct TcpStream<'s> {
    socket: Socket<'s>,
    read: WaitToken,
    write: WaitToken,
}

impl<'s> TcpStream<'s> {
    pub(super) const fn new(socket: Socket<'s>) -> Self {
        Self {
            socket,
            read: WaitToken::new(Direction::Read),
            write: WaitToken::new(Direction::Write),
        }
    }

    /// Connects to a given address.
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
        addr: SocketAddr,
    ) -> Result<Self, NetError> {
        let socket = Socket::connect_stream(&ctx.resources.io_waiters, ctx.selector, &addr).await?;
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

    /// Enables TCP keepalive.
    ///
    /// Once the connection is idle for `idle`, a probe is sent every `interval`, and the
    /// connection is considered dead after `count` unanswered probes. On Linux the same total
    /// (`idle + interval * count`) also limits how long sent data may stay unacknowledged
    /// (`TCP_USER_TIMEOUT`).
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails, or if the total doesn't fit into `TCP_USER_TIMEOUT`.
    pub fn set_keepalive(
        &self,
        idle: Duration,
        interval: Duration,
        count: u32,
    ) -> rustix::io::Result<()> {
        self.socket.set_keepalive(idle, interval, count)
    }

    /// Returns local address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn local_addr(&self) -> rustix::io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Returns peer address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn peer_addr(&self) -> rustix::io::Result<SocketAddr> {
        self.socket
            .peer_addr()?
            .ok_or(Errno::AFNOSUPPORT)?
            .try_into()
    }

    /// Splits the [`TcpStream`] into two halves: reader and writer.
    pub const fn split(&mut self) -> (BorrowedReadHalf<'_, 's>, BorrowedWriteHalf<'_, 's>) {
        (
            BorrowedReadHalf::new(&self.socket, &mut self.read),
            BorrowedWriteHalf::new(&self.socket, &mut self.write),
        )
    }

    /// Splits the [`TcpStream`] into two halves that own it together: reader and writer.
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

impl AsyncRead for TcpStream<'_> {
    type Error = NetError;

    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.recv(&mut self.read, buf)
    }
}

impl AsyncWrite for TcpStream<'_> {
    type Error = NetError;

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.send(&mut self.write, buf)
    }

    fn flush(&mut self) -> impl Future<Output = Result<(), NetError>> {
        core::future::ready(Ok(()))
    }
}

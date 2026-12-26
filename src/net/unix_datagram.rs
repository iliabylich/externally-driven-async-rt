use rustix::net::{AddressFamily, SocketAddrUnix, SocketType};

use crate::{context::Context, io::WaitToken, selector::Direction};

use super::{NetError, socket::Socket};

/// A Unix datagram socket.
#[must_use]
pub struct UnixDatagram<'s> {
    socket: Socket<'s>,
    read: WaitToken,
    write: WaitToken,
}

impl<'s> UnixDatagram<'s> {
    const fn new(socket: Socket<'s>) -> Self {
        Self {
            socket,
            read: WaitToken::new(Direction::Read),
            write: WaitToken::new(Direction::Write),
        }
    }

    /// Binds on a given address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails or if all [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds) fd slots
    /// are taken.
    pub fn bind<E: 'static, const TASK_SIZE: usize>(
        ctx: &Context<'s, E, TASK_SIZE>,
        addr: &SocketAddrUnix,
    ) -> Result<Self, NetError> {
        let socket = Socket::new(
            &ctx.resources.io_waiters,
            ctx.selector,
            AddressFamily::UNIX,
            SocketType::DGRAM,
        )?;
        socket.bind(addr)?;
        Ok(Self::new(socket))
    }

    /// Creates a socket that is not bound to any address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails or if all [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds) fd slots
    /// are taken.
    pub fn unbound<E: 'static, const TASK_SIZE: usize>(
        ctx: &Context<'s, E, TASK_SIZE>,
    ) -> Result<Self, NetError> {
        let socket = Socket::new(
            &ctx.resources.io_waiters,
            ctx.selector,
            AddressFamily::UNIX,
            SocketType::DGRAM,
        )?;
        Ok(Self::new(socket))
    }

    /// Sends a given buffer to a given address without waiting.
    ///
    /// The kernel doesn't report when a peer that this socket is not connected to has space again.
    /// Use [`connect`](Self::connect) and [`send`](Self::send) to wait for a single peer on Linux.
    ///
    /// # Errors
    ///
    /// Returns [`Errno::AGAIN`](rustix::io::Errno::AGAIN) on Linux or
    /// [`Errno::NOBUFS`](rustix::io::Errno::NOBUFS) on macOS if the receive queue of the peer is
    /// full, or another error if the syscall fails.
    pub fn send_to(&self, buf: &[u8], addr: &SocketAddrUnix) -> rustix::io::Result<usize> {
        self.socket.try_send_to(buf, addr)
    }

    /// Receives a datagram from any sender into a given buffer,
    /// returns its size and the sender address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn recv_from<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = Result<(usize, SocketAddrUnix), NetError>> {
        let recv = self.socket.recv_from(&mut self.read, buf);
        async move {
            let (len, addr) = recv.await?;
            let addr = match addr {
                Some(addr) => addr.try_into()?,
                None => SocketAddrUnix::new("")?,
            };
            Ok((len, addr))
        }
    }

    /// Connects to a given address, which makes it the peer of [`send`](Self::send) and [`recv`](Self::recv).
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn connect(&self, addr: &SocketAddrUnix) -> rustix::io::Result<()> {
        self.socket.connect(addr)
    }

    /// Sends a given buffer to the connected peer, see [`connect`](Self::connect).
    ///
    /// If the receive queue of the peer is full, on Linux this method waits until there is space.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails, on macOS that includes
    /// [`Errno::NOBUFS`](rustix::io::Errno::NOBUFS) if the receive queue of the peer is full.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn send<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.send(&mut self.write, buf)
    }

    /// Receives a datagram from the connected peer into a given buffer, see [`connect`](Self::connect).
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn recv<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = Result<usize, NetError>> {
        self.socket.recv(&mut self.read, buf)
    }

    /// Returns local address.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn local_addr(&self) -> rustix::io::Result<SocketAddrUnix> {
        self.socket.local_addr()
    }
}

use core::net::SocketAddr;

use rustix::{
    io::Errno,
    net::{SocketType, addr::SocketAddrArg},
};

use crate::{context::Context, io::WaitToken, selector::Direction};

use super::{NetError, TcpStream, socket::Socket};

/// A TCP listener.
#[must_use]
pub struct TcpListener<'s> {
    socket: Socket<'s>,
    read: WaitToken,
}

impl<'s> TcpListener<'s> {
    /// Binds on a given address with `SO_REUSEADDR` set, starts listening.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails or if all [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds) fd slots
    /// are taken.
    pub fn bind<E: 'static, const TASK_SIZE: usize>(
        ctx: &Context<'s, E, TASK_SIZE>,
        addr: SocketAddr,
    ) -> Result<Self, NetError> {
        let socket = Socket::new(
            &ctx.resources.io_waiters,
            ctx.selector,
            addr.as_any().address_family(),
            SocketType::STREAM,
        )?;
        socket.set_reuseaddr()?;
        socket.bind(&addr)?;
        socket.listen()?;
        Ok(Self {
            socket,
            read: WaitToken::new(Direction::Read),
        })
    }

    /// Accepts incoming connection.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails or if all [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds) fd slots
    /// are taken.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn accept(&mut self) -> Result<(TcpStream<'s>, SocketAddr), NetError> {
        let (socket, addr) = self.socket.accept(&mut self.read).await?;
        Ok((
            TcpStream::new(socket),
            addr.ok_or(Errno::AFNOSUPPORT)?.try_into()?,
        ))
    }

    /// Returns local address, useful when you bind on port 0.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn local_addr(&self) -> rustix::io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

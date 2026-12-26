use core::cell::RefCell;

use rustls::client::UnbufferedClientConnection;

use crate::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
};

use super::{
    TlsError, TlsReadHalf, TlsWriteHalf,
    tls_state::{Request, Step, TlsState},
};

/// A TLS client stream on top of another stream, e.g. [`TcpStream`].
///
/// Built on rustls' unbuffered API, so it works without `std`. The connection and the buffers
/// are given by the caller, the stream itself allocates nothing, but rustls does internally, so
/// the program needs a global allocator.
///
/// Data accepted by [`write`](AsyncWrite::write) is encrypted right away but sent by the next
/// [`write`](AsyncWrite::write), [`read`](AsyncRead::read) or [`flush`](AsyncWrite::flush).
#[must_use]
pub struct TlsStream<'b, S> {
    inner: S,
    state: RefCell<TlsState<'b>>,
}

impl<'b, S, E> TlsStream<'b, S>
where
    S: AsyncRead<Error = E> + AsyncWrite<Error = E>,
{
    /// Performs a TLS handshake of `conn` over an already connected `inner` stream.
    ///
    /// The buffers should be at least [`INCOMING_LEN`](super::INCOMING_LEN),
    /// [`OUTGOING_LEN`](super::OUTGOING_LEN) and [`PLAINTEXT_LEN`](super::PLAINTEXT_LEN) bytes
    /// long, a message that doesn't fit is a [`TlsError::MessageTooLarge`] error.
    ///
    /// # Errors
    ///
    /// Returns an error if the wrapped stream fails or the handshake fails.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe: dropping it drops the stream in the middle of a handshake.
    pub async fn connect(
        inner: S,
        conn: UnbufferedClientConnection,
        incoming: &'b mut [u8],
        outgoing: &'b mut [u8],
        plaintext: &'b mut [u8],
    ) -> Result<Self, TlsError<E>> {
        let mut stream = Self {
            inner,
            state: RefCell::new(TlsState::new(conn, incoming, outgoing, plaintext)),
        };
        loop {
            stream.transmit().await?;
            match stream.state.get_mut().process(Request::Nothing)? {
                Step::Transmit => {}
                Step::Receive => stream.receive().await?,
                Step::Idle | Step::PlaintextFull => break,
                Step::Accepted(_) | Step::Closed => return Err(TlsError::Closed),
            }
        }
        stream.transmit().await?;
        Ok(stream)
    }

    /// Sends a TLS `close_notify` alert, the peer reads it as the end of the stream.
    ///
    /// Reading is still possible until the peer closes its side.
    ///
    /// To close the connection cleanly, keep calling [`read`](AsyncRead::read) until it returns `0`
    /// before dropping the stream. If it's dropped with unread data, which includes the session
    /// tickets that TLS 1.3 servers send after the handshake, the OS may reset the connection, and
    /// the peer gets an error instead of the end of the stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the wrapped stream fails, or [`TlsError::UnreadData`] if the
    /// plaintext buffer is full of received data.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn close(&mut self) -> Result<(), TlsError<E>> {
        loop {
            self.transmit().await?;
            match self.state.get_mut().process(Request::CloseNotify)? {
                Step::Transmit => {}
                Step::Receive => self.receive().await?,
                Step::PlaintextFull => return Err(TlsError::UnreadData),
                Step::Idle | Step::Accepted(_) | Step::Closed => break,
            }
        }
        self.transmit().await?;
        self.inner.flush().await.map_err(TlsError::Io)
    }

    /// Returns a reference to the wrapped stream.
    pub const fn get_ref(&self) -> &S {
        &self.inner
    }

    async fn transmit(&mut self) -> Result<(), TlsError<E>> {
        let state = self.state.get_mut();
        while !state.pending().is_empty() {
            let len = self
                .inner
                .write(state.pending())
                .await
                .map_err(TlsError::Io)?;
            state.sent(len)?;
        }
        Ok(())
    }

    async fn receive(&mut self) -> Result<(), TlsError<E>> {
        let state = self.state.get_mut();
        let len = self
            .inner
            .read(state.spare()?)
            .await
            .map_err(TlsError::Io)?;
        state.received(len)
    }
}

impl<'b, 's> TlsStream<'b, TcpStream<'s>> {
    /// Splits the [`TlsStream`] into two halves: reader and writer.
    pub const fn split(&mut self) -> (TlsReadHalf<'_, 'b, 's>, TlsWriteHalf<'_, 'b, 's>) {
        let (rx, tx) = self.inner.split();
        (
            TlsReadHalf::new(rx, &self.state),
            TlsWriteHalf::new(tx, &self.state),
        )
    }
}

impl<'b, 's> TlsStream<'b, UnixStream<'s>> {
    /// Splits the [`TlsStream`] into two halves: reader and writer.
    pub const fn split(&mut self) -> (TlsReadHalf<'_, 'b, 's>, TlsWriteHalf<'_, 'b, 's>) {
        let (rx, tx) = self.inner.split();
        (
            TlsReadHalf::new(rx, &self.state),
            TlsWriteHalf::new(tx, &self.state),
        )
    }
}

impl<S, E> AsyncRead for TlsStream<'_, S>
where
    S: AsyncRead<Error = E> + AsyncWrite<Error = E>,
{
    type Error = TlsError<E>;

    /// Returns `0` once the peer has sent a `close_notify` and all data before it is read.
    ///
    /// # Errors
    ///
    /// Returns [`TlsError::UnexpectedEof`] if the wrapped stream is closed without a
    /// `close_notify`.
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, TlsError<E>> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let state = self.state.get_mut();
            if state.has_plaintext() {
                return Ok(state.take_plaintext(buf));
            }
            if state.peer_closed {
                return Ok(0);
            }
            match state.process(Request::Nothing)? {
                Step::Transmit => self.transmit().await?,
                Step::PlaintextFull => {}
                Step::Receive | Step::Idle => {
                    if state.has_plaintext() || state.peer_closed {
                        continue;
                    }
                    self.transmit().await?;
                    self.receive().await?;
                }
                Step::Accepted(_) | Step::Closed => return Ok(0),
            }
        }
    }
}

impl<S, E> AsyncWrite for TlsStream<'_, S>
where
    S: AsyncRead<Error = E> + AsyncWrite<Error = E>,
{
    type Error = TlsError<E>;

    /// # Errors
    ///
    /// Returns [`TlsError::UnreadData`] if the plaintext buffer is full of received data.
    async fn write(&mut self, buf: &[u8]) -> Result<usize, TlsError<E>> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            self.transmit().await?;
            match self.state.get_mut().process(Request::Write(buf))? {
                Step::Accepted(len) => return Ok(len),
                Step::Transmit => {}
                Step::Receive => self.receive().await?,
                Step::PlaintextFull => return Err(TlsError::UnreadData),
                Step::Idle | Step::Closed => return Err(TlsError::Closed),
            }
        }
    }

    async fn flush(&mut self) -> Result<(), TlsError<E>> {
        loop {
            self.transmit().await?;
            match self.state.get_mut().process(Request::Nothing)? {
                Step::Transmit => {}
                Step::Receive
                | Step::Idle
                | Step::PlaintextFull
                | Step::Accepted(_)
                | Step::Closed => break,
            }
        }
        self.inner.flush().await.map_err(TlsError::Io)
    }
}

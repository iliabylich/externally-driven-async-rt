use core::time::Duration;

use rustix::time::{ClockId, clock_gettime};
use rustls::{
    client::UnbufferedClientConnection,
    pki_types::UnixTime,
    time_provider::TimeProvider,
    unbuffered::{ConnectionState, EncodeError, EncryptError, UnbufferedStatus},
};

use crate::io::{AsyncRead, AsyncWrite};

pub use rustls;

const MAX_PLAINTEXT_LEN: usize = 16 * 1024;
const MAX_RECORD_LEN: usize = 5 + MAX_PLAINTEXT_LEN + 2048;
const MAX_HANDSHAKE_MESSAGE_LEN: usize = 0xffff;

/// Recommended length of the `incoming` buffer of [`TlsStream::connect`]: the largest handshake
/// message rustls accepts plus one record.
pub const INCOMING_LEN: usize = MAX_HANDSHAKE_MESSAGE_LEN + MAX_RECORD_LEN;

/// Recommended length of the `outgoing` buffer of [`TlsStream::connect`]: one record.
pub const OUTGOING_LEN: usize = MAX_RECORD_LEN;

/// Recommended length of the `plaintext` buffer of [`TlsStream::connect`]: the payload of one
/// record.
pub const PLAINTEXT_LEN: usize = MAX_PLAINTEXT_LEN;

/// A [`TimeProvider`] that reads the wall clock with `clock_gettime(CLOCK_REALTIME)`.
///
/// rustls needs one to check certificate validity periods when it's built without `std`, pass it
/// to [`ClientConfig::builder_with_details`](rustls::ClientConfig::builder_with_details).
#[derive(Debug, Clone, Copy, Default)]
pub struct RealtimeClock;

impl TimeProvider for RealtimeClock {
    fn current_time(&self) -> Option<UnixTime> {
        let time = clock_gettime(ClockId::Realtime);
        let secs = u64::try_from(time.tv_sec).ok()?;
        let nanos = u32::try_from(time.tv_nsec).ok()?;
        Some(UnixTime::since_unix_epoch(Duration::new(secs, nanos)))
    }
}

/// An error returned by [`TlsStream`].
#[derive(Debug)]
pub enum TlsError<E> {
    /// The wrapped stream failed.
    Io(E),
    /// The TLS protocol failed, e.g. the certificate of the peer is not trusted.
    Tls(rustls::Error),
    /// The wrapped stream was closed without a TLS `close_notify` alert, so the received data
    /// may be truncated.
    UnexpectedEof,
    /// The wrapped stream accepted zero bytes.
    WriteZero,
    /// A handshake message or a record doesn't fit one of the buffers given to
    /// [`TlsStream::connect`].
    MessageTooLarge,
    /// The plaintext buffer is full of received data, it must be read before writing more.
    UnreadData,
    /// The connection is closed in both directions, nothing can be written anymore.
    Closed,
}

impl<E: core::fmt::Display> core::fmt::Display for TlsError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "TLS stream IO error: {err}"),
            Self::Tls(err) => write!(f, "TLS error: {err}"),
            Self::UnexpectedEof => f.write_str("stream closed without a TLS close_notify"),
            Self::WriteZero => f.write_str("stream accepted zero bytes"),
            Self::MessageTooLarge => f.write_str("TLS message doesn't fit the buffer"),
            Self::UnreadData => f.write_str("received data must be read before writing"),
            Self::Closed => f.write_str("TLS connection is closed"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for TlsError<E> {}

impl<E> From<EncodeError> for TlsError<E> {
    fn from(err: EncodeError) -> Self {
        match err {
            EncodeError::InsufficientSize(_) => Self::MessageTooLarge,
            EncodeError::AlreadyEncoded => unreachable!("every handshake record is encoded once"),
        }
    }
}

impl<E> From<EncryptError> for TlsError<E> {
    fn from(err: EncryptError) -> Self {
        match err {
            EncryptError::InsufficientSize(_) => Self::MessageTooLarge,
            EncryptError::EncryptExhausted => Self::Tls(rustls::Error::EncryptError),
        }
    }
}

#[derive(Clone, Copy)]
enum Request<'a> {
    Nothing,
    Write(&'a [u8]),
    CloseNotify,
}

enum Step {
    Transmit,
    Receive,
    Idle,
    PlaintextFull,
    Accepted(usize),
    Closed,
}

/// A TLS client stream on top of another stream, e.g. [`TcpStream`](crate::net::TcpStream).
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
    conn: UnbufferedClientConnection,
    incoming: &'b mut [u8],
    incoming_start: usize,
    incoming_end: usize,
    outgoing: &'b mut [u8],
    outgoing_start: usize,
    outgoing_end: usize,
    plaintext: &'b mut [u8],
    plaintext_start: usize,
    plaintext_end: usize,
    peer_closed: bool,
}

impl<'b, S, E> TlsStream<'b, S>
where
    S: AsyncRead<Error = E> + AsyncWrite<Error = E>,
{
    /// Performs a TLS handshake of `conn` over an already connected `inner` stream.
    ///
    /// The buffers should be at least [`INCOMING_LEN`], [`OUTGOING_LEN`] and [`PLAINTEXT_LEN`]
    /// bytes long, a message that doesn't fit is a [`TlsError::MessageTooLarge`] error.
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
            conn,
            incoming,
            incoming_start: 0,
            incoming_end: 0,
            outgoing,
            outgoing_start: 0,
            outgoing_end: 0,
            plaintext,
            plaintext_start: 0,
            plaintext_end: 0,
            peer_closed: false,
        };
        loop {
            stream.transmit().await?;
            match stream.process(Request::Nothing)? {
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
            match self.process(Request::CloseNotify)? {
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

    fn process(&mut self, request: Request<'_>) -> Result<Step, TlsError<E>> {
        loop {
            let UnbufferedStatus { mut discard, state } = self
                .conn
                .process_tls_records(&mut self.incoming[self.incoming_start..self.incoming_end]);
            let step = match state.map_err(TlsError::Tls)? {
                ConnectionState::ReadTraffic(mut traffic) => loop {
                    let Some(len) = traffic.peek_len() else {
                        break None;
                    };
                    self.plaintext
                        .copy_within(self.plaintext_start..self.plaintext_end, 0);
                    self.plaintext_end = self.plaintext_end.saturating_sub(self.plaintext_start);
                    self.plaintext_start = 0;
                    let Some(free) = self.plaintext.get_mut(self.plaintext_end..) else {
                        break Some(Step::PlaintextFull);
                    };
                    if free.len() < len.get() {
                        if self.plaintext_end == 0 {
                            return Err(TlsError::MessageTooLarge);
                        }
                        break Some(Step::PlaintextFull);
                    }
                    let Some(record) = traffic.next_record() else {
                        break None;
                    };
                    let record = record.map_err(TlsError::Tls)?;
                    discard = discard.saturating_add(record.discard);
                    free[..record.payload.len()].copy_from_slice(record.payload);
                    self.plaintext_end = self.plaintext_end.saturating_add(record.payload.len());
                },
                ConnectionState::EncodeTlsData(mut data) => {
                    let len = data.encode(&mut self.outgoing[self.outgoing_end..])?;
                    self.outgoing_end = self.outgoing_end.saturating_add(len);
                    None
                }
                ConnectionState::TransmitTlsData(data) => {
                    if self.outgoing_start < self.outgoing_end {
                        Some(Step::Transmit)
                    } else {
                        data.done();
                        None
                    }
                }
                ConnectionState::BlockedHandshake => Some(Step::Receive),
                ConnectionState::PeerClosed => {
                    self.peer_closed = true;
                    None
                }
                ConnectionState::Closed => Some(Step::Closed),
                ConnectionState::WriteTraffic(mut traffic) => match request {
                    Request::Nothing => Some(Step::Idle),
                    Request::Write(data) => {
                        let data = &data[..data.len().min(MAX_PLAINTEXT_LEN)];
                        let len = traffic.encrypt(data, &mut self.outgoing[self.outgoing_end..])?;
                        self.outgoing_end = self.outgoing_end.saturating_add(len);
                        Some(Step::Accepted(data.len()))
                    }
                    Request::CloseNotify => {
                        let len =
                            traffic.queue_close_notify(&mut self.outgoing[self.outgoing_end..])?;
                        self.outgoing_end = self.outgoing_end.saturating_add(len);
                        Some(Step::Accepted(0))
                    }
                },
                _ => return Err(TlsError::Tls(rustls::Error::HandshakeNotComplete)),
            };
            self.incoming_start = self
                .incoming_start
                .saturating_add(discard)
                .min(self.incoming_end);
            if let Some(step) = step {
                return Ok(step);
            }
        }
    }

    async fn transmit(&mut self) -> Result<(), TlsError<E>> {
        while self.outgoing_start < self.outgoing_end {
            let len = self
                .inner
                .write(&self.outgoing[self.outgoing_start..self.outgoing_end])
                .await
                .map_err(TlsError::Io)?;
            if len == 0 {
                return Err(TlsError::WriteZero);
            }
            self.outgoing_start = self
                .outgoing_start
                .saturating_add(len)
                .min(self.outgoing_end);
        }
        self.outgoing_start = 0;
        self.outgoing_end = 0;
        Ok(())
    }

    async fn receive(&mut self) -> Result<(), TlsError<E>> {
        self.incoming
            .copy_within(self.incoming_start..self.incoming_end, 0);
        self.incoming_end = self.incoming_end.saturating_sub(self.incoming_start);
        self.incoming_start = 0;
        if self.incoming_end == self.incoming.len() {
            return Err(TlsError::MessageTooLarge);
        }
        let len = self
            .inner
            .read(&mut self.incoming[self.incoming_end..])
            .await
            .map_err(TlsError::Io)?;
        if len == 0 {
            return Err(TlsError::UnexpectedEof);
        }
        self.incoming_end = self
            .incoming_end
            .saturating_add(len)
            .min(self.incoming.len());
        Ok(())
    }

    const fn has_plaintext(&self) -> bool {
        self.plaintext_start < self.plaintext_end
    }

    fn take_plaintext(&mut self, buf: &mut [u8]) -> usize {
        let available = &self.plaintext[self.plaintext_start..self.plaintext_end];
        let len = available.len().min(buf.len());
        buf[..len].copy_from_slice(&available[..len]);
        self.plaintext_start = self.plaintext_start.saturating_add(len);
        if self.plaintext_start == self.plaintext_end {
            self.plaintext_start = 0;
            self.plaintext_end = 0;
        }
        len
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
            if self.has_plaintext() {
                return Ok(self.take_plaintext(buf));
            }
            if self.peer_closed {
                return Ok(0);
            }
            match self.process(Request::Nothing)? {
                Step::Transmit => self.transmit().await?,
                Step::PlaintextFull => {}
                Step::Receive | Step::Idle => {
                    if self.has_plaintext() || self.peer_closed {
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
            match self.process(Request::Write(buf))? {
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
            match self.process(Request::Nothing)? {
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

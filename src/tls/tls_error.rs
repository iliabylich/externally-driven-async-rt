use rustls::unbuffered::{EncodeError, EncryptError};

/// An error returned by [`TlsStream`](super::TlsStream).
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
    /// [`TlsStream::connect`](super::TlsStream::connect).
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

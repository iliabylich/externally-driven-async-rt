mod realtime_clock;
mod tls_error;
mod tls_read_half;
mod tls_state;
mod tls_stream;
mod tls_write_half;

pub use rustls;

pub use self::{
    realtime_clock::RealtimeClock, tls_error::TlsError, tls_read_half::TlsReadHalf,
    tls_stream::TlsStream, tls_write_half::TlsWriteHalf,
};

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

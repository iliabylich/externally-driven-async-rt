use core::{cell::RefCell, task::Poll};

use rustix::io::Errno;

use crate::{
    io::AsyncRead,
    net::{BorrowedReadHalf, NetError},
};

use super::{
    TlsError,
    tls_state::{Request, Step, TlsState},
};

/// Read half of a [`TlsStream`](super::TlsStream).
#[must_use]
pub struct TlsReadHalf<'a, 'b, 's> {
    rx: BorrowedReadHalf<'a, 's>,
    state: &'a RefCell<TlsState<'b>>,
}

impl<'a, 'b, 's> TlsReadHalf<'a, 'b, 's> {
    pub(super) const fn new(
        rx: BorrowedReadHalf<'a, 's>,
        state: &'a RefCell<TlsState<'b>>,
    ) -> Self {
        Self { rx, state }
    }

    fn try_read(&self, buf: &mut [u8]) -> Result<Poll<usize>, TlsError<NetError>> {
        let mut state = self.state.borrow_mut();
        loop {
            if state.has_plaintext() {
                return Ok(Poll::Ready(state.take_plaintext(buf)));
            }
            if state.peer_closed {
                return Ok(Poll::Ready(0));
            }
            match state.process(Request::Nothing)? {
                Step::PlaintextFull => {}
                Step::Transmit | Step::Receive | Step::Idle => {
                    if state.has_plaintext() || state.peer_closed {
                        continue;
                    }
                    match self.rx.try_read(state.spare()?) {
                        Ok(len) => state.received(len)?,
                        Err(Errno::AGAIN) => return Ok(Poll::Pending),
                        Err(errno) => return Err(TlsError::Io(errno.into())),
                    }
                }
                Step::Accepted(_) | Step::Closed => return Ok(Poll::Ready(0)),
            }
        }
    }
}

impl AsyncRead for TlsReadHalf<'_, '_, '_> {
    type Error = TlsError<NetError>;

    /// Returns `0` once the peer has sent a `close_notify` and all data before it is read.
    ///
    /// # Errors
    ///
    /// Returns [`TlsError::UnexpectedEof`] if the wrapped stream is closed without a
    /// `close_notify`.
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, TlsError<NetError>> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if let Poll::Ready(len) = self.try_read(buf)? {
                return Ok(len);
            }
            self.rx.readable().await;
        }
    }
}

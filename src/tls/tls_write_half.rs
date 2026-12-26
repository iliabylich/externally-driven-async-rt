use core::{cell::RefCell, task::Poll};

use rustix::io::Errno;

use crate::{
    io::AsyncWrite,
    net::{BorrowedWriteHalf, NetError},
};

use super::{
    TlsError,
    tls_state::{Request, Step, TlsState},
};

/// Write half of a [`TlsStream`](super::TlsStream).
///
/// Data accepted by [`write`](AsyncWrite::write) is encrypted right away but sent by the next
/// [`write`](AsyncWrite::write) or [`flush`](AsyncWrite::flush), the read half doesn't send it.
#[must_use]
pub struct TlsWriteHalf<'a, 'b, 's> {
    tx: BorrowedWriteHalf<'a, 's>,
    state: &'a RefCell<TlsState<'b>>,
}

impl<'a, 'b, 's> TlsWriteHalf<'a, 'b, 's> {
    pub(super) const fn new(
        tx: BorrowedWriteHalf<'a, 's>,
        state: &'a RefCell<TlsState<'b>>,
    ) -> Self {
        Self { tx, state }
    }

    fn try_transmit(&self) -> Result<Poll<()>, TlsError<NetError>> {
        let mut state = self.state.borrow_mut();
        while !state.pending().is_empty() {
            match self.tx.try_write(state.pending()) {
                Ok(len) => state.sent(len)?,
                Err(Errno::AGAIN) => return Ok(Poll::Pending),
                Err(errno) => return Err(TlsError::Io(errno.into())),
            }
        }
        Ok(Poll::Ready(()))
    }

    async fn transmit(&mut self) -> Result<(), TlsError<NetError>> {
        while self.try_transmit()?.is_pending() {
            self.tx.writable().await;
        }
        Ok(())
    }
}

impl AsyncWrite for TlsWriteHalf<'_, '_, '_> {
    type Error = TlsError<NetError>;

    /// # Errors
    ///
    /// Returns [`TlsError::UnreadData`] if the plaintext buffer is full of received data.
    async fn write(&mut self, buf: &[u8]) -> Result<usize, TlsError<NetError>> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            self.transmit().await?;
            let step = self.state.borrow_mut().process(Request::Write(buf))?;
            match step {
                Step::Accepted(len) => return Ok(len),
                Step::Transmit => {}
                Step::PlaintextFull => return Err(TlsError::UnreadData),
                Step::Receive | Step::Idle | Step::Closed => return Err(TlsError::Closed),
            }
        }
    }

    async fn flush(&mut self) -> Result<(), TlsError<NetError>> {
        loop {
            self.transmit().await?;
            let step = self.state.borrow_mut().process(Request::Nothing)?;
            match step {
                Step::Transmit => {}
                Step::Receive
                | Step::Idle
                | Step::PlaintextFull
                | Step::Accepted(_)
                | Step::Closed => break,
            }
        }
        self.tx.flush().await.map_err(TlsError::Io)
    }
}

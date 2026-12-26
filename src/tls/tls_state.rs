use rustls::{
    client::UnbufferedClientConnection,
    unbuffered::{ConnectionState, UnbufferedStatus},
};

use super::{MAX_PLAINTEXT_LEN, TlsError};

#[derive(Clone, Copy)]
pub(super) enum Request<'a> {
    Nothing,
    Write(&'a [u8]),
    CloseNotify,
}

pub(super) enum Step {
    Transmit,
    Receive,
    Idle,
    PlaintextFull,
    Accepted(usize),
    Closed,
}

pub(super) struct TlsState<'b> {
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
    pub(super) peer_closed: bool,
}

impl<'b> TlsState<'b> {
    pub(super) const fn new(
        conn: UnbufferedClientConnection,
        incoming: &'b mut [u8],
        outgoing: &'b mut [u8],
        plaintext: &'b mut [u8],
    ) -> Self {
        Self {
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
        }
    }

    pub(super) fn process<E>(&mut self, request: Request<'_>) -> Result<Step, TlsError<E>> {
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

    pub(super) fn pending(&self) -> &[u8] {
        &self.outgoing[self.outgoing_start..self.outgoing_end]
    }

    pub(super) fn sent<E>(&mut self, len: usize) -> Result<(), TlsError<E>> {
        if len == 0 {
            return Err(TlsError::WriteZero);
        }
        self.outgoing_start = self
            .outgoing_start
            .saturating_add(len)
            .min(self.outgoing_end);
        if self.outgoing_start == self.outgoing_end {
            self.outgoing_start = 0;
            self.outgoing_end = 0;
        }
        Ok(())
    }

    pub(super) fn spare<E>(&mut self) -> Result<&mut [u8], TlsError<E>> {
        self.incoming
            .copy_within(self.incoming_start..self.incoming_end, 0);
        self.incoming_end = self.incoming_end.saturating_sub(self.incoming_start);
        self.incoming_start = 0;
        if self.incoming_end == self.incoming.len() {
            return Err(TlsError::MessageTooLarge);
        }
        Ok(&mut self.incoming[self.incoming_end..])
    }

    pub(super) fn received<E>(&mut self, len: usize) -> Result<(), TlsError<E>> {
        if len == 0 {
            return Err(TlsError::UnexpectedEof);
        }
        self.incoming_end = self
            .incoming_end
            .saturating_add(len)
            .min(self.incoming.len());
        Ok(())
    }

    pub(super) const fn has_plaintext(&self) -> bool {
        self.plaintext_start < self.plaintext_end
    }

    pub(super) fn take_plaintext(&mut self, buf: &mut [u8]) -> usize {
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

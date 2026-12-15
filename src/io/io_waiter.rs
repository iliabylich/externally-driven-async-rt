use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use rustix::io::Errno;

use crate::{
    data::waker_slot::WakerSlot,
    selector::{Direction, Directions},
};

#[derive(Default)]
#[must_use]
pub(crate) struct IoWaiter {
    ready: Cell<Directions>,
    reader: WakerSlot,
    writer: WakerSlot,
}

impl IoWaiter {
    pub(super) fn reset(&self) {
        self.ready.set(Directions::Both);
    }

    pub(super) fn wake(&self, ready: Directions) {
        for direction in [Direction::Read, Direction::Write] {
            if !ready.contains(direction) {
                continue;
            }
            self.ready.update(|ready| ready.with(direction));
            if let Some(waker) = self.waker(direction).take() {
                waker.wake();
            }
        }
    }

    pub(crate) fn clear(&self, direction: Direction) {
        self.ready.update(|ready| ready.without(direction));
    }

    pub(crate) const fn ready<'w>(&'w self, token: &'w mut WaitToken) -> Ready<'w> {
        Ready { io: self, token }
    }

    pub(crate) async fn retry<T>(
        &self,
        token: &mut WaitToken,
        mut op: impl FnMut() -> rustix::io::Result<T>,
    ) -> rustix::io::Result<T> {
        loop {
            self.ready(token).await;
            match op() {
                Err(Errno::INTR) => {}
                Err(Errno::AGAIN) => self.clear(token.0),
                result => return result,
            }
        }
    }

    const fn waker(&self, direction: Direction) -> &WakerSlot {
        match direction {
            Direction::Read => &self.reader,
            Direction::Write => &self.writer,
        }
    }
}

#[must_use]
pub(crate) struct WaitToken(Direction);

impl WaitToken {
    pub(crate) const fn new(direction: Direction) -> Self {
        Self(direction)
    }
}

#[must_use = "futures do nothing unless polled"]
pub(crate) struct Ready<'w> {
    io: &'w IoWaiter,
    token: &'w mut WaitToken,
}

impl Future for Ready<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let direction = self.token.0;
        if self.io.ready.get().contains(direction) {
            return Poll::Ready(());
        }
        self.io.waker(direction).store(cx.waker());
        Poll::Pending
    }
}

impl Drop for Ready<'_> {
    fn drop(&mut self) {
        self.io.waker(self.token.0).drop();
    }
}

use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use crate::waker_slot::WakerSlot;

#[must_use]
pub(crate) struct Notification {
    pending: Cell<bool>,
    waker: WakerSlot,
}

impl Notification {
    pub(crate) const fn new() -> Self {
        Self {
            pending: Cell::new(false),
            waker: WakerSlot::new(),
        }
    }

    pub(crate) fn fire(&self) {
        self.pending.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    pub(crate) const fn notified(&self) -> Notified<'_> {
        Notified {
            notification: Some(self),
        }
    }
}

/// A future returned by [`Context::notified`](crate::Context::notified).
#[must_use = "futures do nothing unless polled"]
pub struct Notified<'n> {
    notification: Option<&'n Notification>,
}

impl Future for Notified<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Some(notification) = self.notification else {
            unreachable!("a finished notified future can't be polled again");
        };
        if !notification.pending.replace(false) {
            notification.waker.store(cx.waker());
            return Poll::Pending;
        }
        self.get_mut().notification = None;
        Poll::Ready(())
    }
}

impl Drop for Notified<'_> {
    fn drop(&mut self) {
        if let Some(notification) = self.notification {
            drop(notification.waker.take());
        }
    }
}

#[cfg(test)]
mod tests;

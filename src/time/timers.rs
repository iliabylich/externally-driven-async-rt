use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use crate::{
    BlobTooSmallError, NotEnoughResources,
    data::{
        blob::Blob, indexed_min_heap::IndexedMinHeap, object_pool::ObjectPool,
        waker_slot::WakerSlot,
    },
    time::Instant,
};

#[must_use]
pub(crate) struct Timers<'s> {
    wakers: ObjectPool<'s, WakerSlot>,
    armed: IndexedMinHeap<'s, Instant>,
}

impl<'s> Timers<'s> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(ObjectPool::<WakerSlot>::required_size(capacity))
            .saturating_add(IndexedMinHeap::<Instant>::required_size(capacity))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'s>) -> Result<Self, BlobTooSmallError> {
        let wakers = ObjectPool::new(capacity, blob)?;
        let armed = IndexedMinHeap::new(capacity, blob)?;
        Ok(Self { wakers, armed })
    }

    fn alloc(&self, deadline: Instant, waker: &Waker) -> Result<usize, NotEnoughResources> {
        let (idx, slot) = self.wakers.alloc().ok_or(NotEnoughResources::Timers)?;
        slot.store(waker);
        self.armed.insert(idx, deadline);
        Ok(idx)
    }

    pub(crate) const fn sleep_until(&'s self, deadline: Instant) -> Sleep<'s> {
        Sleep {
            timers: self,
            deadline,
            idx: None,
        }
    }

    fn set_waker(&self, idx: usize, waker: &Waker) {
        self.wakers[idx].store(waker);
    }

    fn release(&self, idx: usize) {
        self.wakers[idx].drop();
        self.armed.try_remove(idx);
        self.wakers.free(idx);
    }

    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        let (_, deadline) = self.armed.peek()?;
        Some(deadline)
    }

    pub(crate) fn take_expired(&self, now: Instant) -> Option<Waker> {
        let (idx, deadline) = self.armed.peek()?;
        if deadline > now {
            return None;
        }
        self.armed.remove(idx);
        let Some(waker) = self.wakers[idx].take() else {
            unreachable!("armed timer {idx} has no waker");
        };
        Some(waker)
    }
}

/// A future returned by [`Context::sleep`](crate::Context::sleep).
#[must_use = "futures do nothing unless polled"]
pub struct Sleep<'t> {
    timers: &'t Timers<'t>,
    deadline: Instant,
    idx: Option<usize>,
}

impl Future for Sleep<'_> {
    type Output = Result<(), NotEnoughResources>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if Instant::now() >= this.deadline {
            if let Some(idx) = this.idx.take() {
                this.timers.release(idx);
            }
            return Poll::Ready(Ok(()));
        }
        match this.idx {
            Some(idx) => this.timers.set_waker(idx, cx.waker()),
            None => this.idx = Some(this.timers.alloc(this.deadline, cx.waker())?),
        }
        Poll::Pending
    }
}

impl Drop for Sleep<'_> {
    fn drop(&mut self) {
        if let Some(idx) = self.idx {
            self.timers.release(idx);
        }
    }
}

use core::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use crate::{
    NotEnoughResources,
    data::{
        indexed_min_heap::IndexedMinHeap,
        pool::{ObjectPool, VersionedIndex},
    },
    time::Instant,
    waker_slot::WakerSlot,
};

#[must_use]
pub(crate) struct Timers<const N: usize> {
    now: fn() -> Instant,
    pool: ObjectPool<TimerEntry, N>,
    armed: IndexedMinHeap<(Instant, u64), N>,
    next_seq: Cell<u64>,
}

#[must_use]
struct TimerEntry {
    waker: WakerSlot,
}

type TimerIndex = VersionedIndex<TimerEntry>;

impl<const N: usize> Timers<N> {
    pub(crate) const fn new(now: fn() -> Instant) -> Self {
        Self {
            now,
            pool: ObjectPool::new(
                [const {
                    TimerEntry {
                        waker: WakerSlot::new(),
                    }
                }; N],
            ),
            armed: IndexedMinHeap::new(),
            next_seq: Cell::new(0),
        }
    }

    pub(crate) fn now(&self) -> Instant {
        (self.now)()
    }

    fn entry(&self, index: TimerIndex) -> &TimerEntry {
        let Some(timer) = self.pool.get_versioned(index) else {
            unreachable!("stale timer {}/{}", index.idx(), index.version);
        };
        timer
    }

    fn alloc(&self, deadline: Instant, waker: &Waker) -> Result<TimerIndex, NotEnoughResources> {
        let (index, timer) = self.pool.alloc().ok_or(NotEnoughResources::Timers)?;
        let seq = self.next_seq.get();
        self.next_seq.set(seq.wrapping_add(1));
        timer.waker.store(waker);
        self.armed.insert(index.idx(), (deadline, seq));
        Ok(index)
    }

    pub(crate) const fn sleep_until(&self, deadline: Instant) -> Sleep<'_, N> {
        Sleep {
            timers: Some(self),
            deadline,
            index: None,
        }
    }

    fn set_waker(&self, index: TimerIndex, waker: &Waker) {
        self.entry(index).waker.store(waker);
    }

    fn release(&self, index: TimerIndex) {
        let timer = self.entry(index);
        timer.waker.drop();
        if self.armed.contains(index.idx()) {
            self.armed.remove(index.idx());
        }
        self.pool.free(index);
    }

    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        let (_, (deadline, _)) = self.armed.peek()?;
        Some(deadline)
    }

    pub(crate) fn take_expired(&self, now: Instant) -> Option<Waker> {
        let (idx, (deadline, _)) = self.armed.peek()?;
        if deadline > now {
            return None;
        }
        self.armed.remove(idx);
        let (_, timer) = self.pool.get(idx);
        let Some(waker) = timer.waker.take() else {
            unreachable!("armed timer {idx} has no waker");
        };
        Some(waker)
    }
}

/// A future returned by [`Context::sleep`](crate::Context::sleep).
#[must_use = "futures do nothing unless polled"]
pub struct Sleep<'t, const N: usize> {
    timers: Option<&'t Timers<N>>,
    deadline: Instant,
    index: Option<TimerIndex>,
}

impl<const N: usize> Future for Sleep<'_, N> {
    type Output = Result<(), NotEnoughResources>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(timers) = this.timers else {
            unreachable!("a finished sleep can't be polled again");
        };
        if timers.now() >= this.deadline {
            if let Some(index) = this.index.take() {
                timers.release(index);
            }
            this.timers = None;
            return Poll::Ready(Ok(()));
        }
        if let Some(index) = this.index {
            timers.set_waker(index, cx.waker());
            return Poll::Pending;
        }
        match timers.alloc(this.deadline, cx.waker()) {
            Ok(index) => {
                this.index = Some(index);
                Poll::Pending
            }
            Err(err) => {
                this.timers = None;
                Poll::Ready(Err(err))
            }
        }
    }
}

impl<const N: usize> Drop for Sleep<'_, N> {
    fn drop(&mut self) {
        if let Some(timers) = self.timers
            && let Some(index) = self.index
        {
            timers.release(index);
        }
    }
}

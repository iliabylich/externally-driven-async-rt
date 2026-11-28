use core::{
    cell::Cell,
    future::Future,
    task::{Poll, Waker},
};

use crate::{claimed::Claimed, data::pool::VersionedIndex, tasks::TaskEntry};

#[must_use]
pub(super) struct PoolTask<const SIZE: usize> {
    entry: TaskEntry<SIZE>,
    join: Cell<JoinState>,
}

enum JoinState {
    Attached,
    Waiting(Waker),
    Finished,
    Detached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Slot {
    Keep,
    Free,
}

impl<const SIZE: usize> PoolTask<SIZE> {
    pub(super) const fn new() -> Self {
        Self {
            entry: TaskEntry::new(),
            join: Cell::new(JoinState::Attached),
        }
    }

    pub(super) fn write_future<'sel, Fut>(&'static self, claimed: Claimed<'sel>, future: Fut)
    where
        Fut: Future + 'sel,
    {
        self.join.set(JoinState::Attached);
        self.entry.write_future(claimed, future);
    }

    pub(super) const fn has_task(&self) -> bool {
        self.entry.has_task()
    }

    pub(super) fn poll(&'static self, waker: &Waker) -> Slot {
        if self.entry.poll(waker).is_pending() {
            return Slot::Keep;
        }
        match self.join.replace(JoinState::Finished) {
            JoinState::Attached => Slot::Keep,
            JoinState::Waiting(join_waker) => {
                join_waker.wake();
                Slot::Keep
            }
            JoinState::Detached => Slot::Free,
            JoinState::Finished => unreachable!("a task can't finish twice"),
        }
    }

    /// # Safety
    ///
    /// The task must have been written with `write_future::<Fut>` since its last `clear`.
    pub(super) unsafe fn poll_join<Fut: Future>(&self, waker: &Waker) -> Poll<Fut::Output> {
        match self.join.replace(JoinState::Waiting(waker.clone())) {
            JoinState::Attached | JoinState::Waiting(_) => Poll::Pending,
            JoinState::Finished => {
                self.join.set(JoinState::Finished);
                // SAFETY: the caller guarantees that the task was written with `Fut`.
                Poll::Ready(unsafe { self.entry.take_output::<Fut>() })
            }
            JoinState::Detached => unreachable!("a detached task has no join handle"),
        }
    }

    pub(super) fn drop_join(&self) -> Slot {
        match self.join.replace(JoinState::Detached) {
            JoinState::Attached | JoinState::Waiting(_) => Slot::Keep,
            JoinState::Finished => Slot::Free,
            JoinState::Detached => unreachable!("a join handle can't be dropped twice"),
        }
    }

    pub(super) fn clear(&self) {
        self.join.set(JoinState::Attached);
        self.entry.clear();
    }
}

pub(super) type TaskId<const SIZE: usize> = VersionedIndex<PoolTask<SIZE>>;

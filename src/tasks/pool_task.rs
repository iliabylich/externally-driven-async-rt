use core::{
    cell::Cell,
    future::Future,
    task::{Context, Poll, Waker},
};

use crate::data::{
    type_erased_inline_future::{OutputKey, TypeErasedInlineFuture},
    versioned_object_pool::VersionedIndex,
};

#[must_use]
pub(super) struct PoolTask<'s, const SIZE: usize> {
    future: TypeErasedInlineFuture<'s, SIZE>,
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

impl<const SIZE: usize> Default for PoolTask<'_, SIZE> {
    fn default() -> Self {
        Self {
            future: TypeErasedInlineFuture::empty(),
            join: Cell::new(JoinState::Attached),
        }
    }
}

impl<'s, const SIZE: usize> PoolTask<'s, SIZE> {
    pub(super) fn write_future<Fut>(&self, future: Fut) -> OutputKey<'_, 's, SIZE, Fut::Output>
    where
        Fut: Future + 's,
    {
        self.join.set(JoinState::Attached);
        self.future.write_future(future)
    }

    pub(super) const fn has_task(&self) -> bool {
        !self.future.is_empty()
    }

    pub(super) fn poll(&self, waker: &Waker) -> Slot {
        if !self.future.is_future() {
            return Slot::Keep;
        }
        if self
            .future
            .poll(&mut Context::from_waker(waker))
            .is_pending()
        {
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

    pub(super) fn poll_join<T>(&self, key: &OutputKey<'_, 's, SIZE, T>, waker: &Waker) -> Poll<T> {
        match self.join.replace(JoinState::Waiting(waker.clone())) {
            JoinState::Attached | JoinState::Waiting(_) => Poll::Pending,
            JoinState::Finished => {
                self.join.set(JoinState::Finished);
                Poll::Ready(self.future.take_output(key))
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
        self.future.clear();
    }
}

pub(super) type TaskId<'s, const SIZE: usize> = VersionedIndex<PoolTask<'s, SIZE>>;

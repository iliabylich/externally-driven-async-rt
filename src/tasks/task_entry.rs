use core::{
    cell::Cell,
    future::Future,
    task::{Context, Poll, Waker},
};

use crate::data::type_erased_inline_future::{OutputKey, TypeErasedInlineFuture};

#[must_use]
pub(super) struct TaskEntry<'s, const SIZE: usize> {
    future: TypeErasedInlineFuture<'s, SIZE>,
    state: Cell<State>,
}

#[derive(Clone, Copy)]
enum State {
    Empty,
    Idle,
    Polling,
    Finished,
}

impl<'s, const SIZE: usize> TaskEntry<'s, SIZE> {
    pub(super) const fn new() -> Self {
        Self {
            future: TypeErasedInlineFuture::empty(),
            state: Cell::new(State::Empty),
        }
    }

    pub(super) fn write_future<Fut>(&self, future: Fut) -> OutputKey<'_, 's, SIZE, Fut::Output>
    where
        Fut: Future + 's,
    {
        if !matches!(self.state.get(), State::Empty) {
            unreachable!("the task entry is already occupied");
        }
        let key = self.future.write_future(future);
        self.state.set(State::Idle);
        key
    }

    pub(super) fn take_output<T>(&self, key: &OutputKey<'_, 's, SIZE, T>) -> T {
        let State::Finished = self.state.get() else {
            unreachable!("only a finished task has an output");
        };
        self.state.set(State::Empty);
        self.future.take_output(key)
    }

    pub(super) const fn has_task(&self) -> bool {
        matches!(
            self.state.get(),
            State::Idle | State::Polling | State::Finished
        )
    }

    pub(super) fn poll(&self, waker: &Waker) -> Poll<()> {
        match self.state.replace(State::Polling) {
            State::Idle => {}
            State::Polling => {
                unreachable!(
                    "a task can't be polled while it's being polled or after its poll panicked"
                )
            }
            stale @ (State::Empty | State::Finished) => {
                self.state.set(stale);
                return Poll::Pending;
            }
        }
        let polled = self.future.poll(&mut Context::from_waker(waker));
        if polled.is_pending() {
            self.state.set(State::Idle);
            return Poll::Pending;
        }
        self.state.set(State::Finished);
        Poll::Ready(())
    }

    pub(super) fn clear(&self) {
        self.state.set(State::Empty);
        self.future.clear();
    }
}

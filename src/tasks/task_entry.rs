use core::{
    cell::Cell,
    future::Future,
    task::{Context, Poll, Waker},
};

use crate::data::type_erased_inline_future::TypeErasedInlineFuture;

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

    pub(super) fn write_future<Fut>(&self, future: Fut)
    where
        Fut: Future + 's,
    {
        if !matches!(self.state.get(), State::Empty) {
            unreachable!("the task entry is already occupied");
        }
        self.future.write_future(future);
        self.state.set(State::Idle);
    }

    /// # Safety
    ///
    /// The entry must have been written with `write_future::<Fut>` since its last `clear`.
    pub(super) unsafe fn take_output<Fut: Future>(&self) -> Fut::Output {
        let State::Finished = self.state.get() else {
            unreachable!("only a finished task has an output");
        };
        self.state.set(State::Empty);
        // SAFETY: the caller guarantees that the entry holds a `Fut`, and it's `Finished`, so its
        // inline future holds a `Fut::Output`.
        unsafe { self.future.take_output::<Fut::Output>() }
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

#[cfg(test)]
mod tests {
    use core::{
        sync::atomic::{AtomicBool, Ordering::Relaxed},
        task::{Poll, Waker},
    };

    use crate::{
        tasks::TaskEntry,
        testing::{FixedFuture, FlagOnDrop},
    };

    #[test]
    fn futures_up_to_its_size_fit() {
        #[repr(align(16))]
        struct Align16;

        const SIZE: usize = size_of::<FixedFuture<[u8; 100]>>();
        let bytes = TaskEntry::<SIZE>::new();
        let aligned = TaskEntry::<SIZE>::new();
        bytes.write_future(FixedFuture::new([1u8; 100]));
        aligned.write_future(FixedFuture::new((Align16, [2u8; 80])));
        for entry in [&bytes, &aligned] {
            assert_eq!(entry.poll(Waker::noop()), Poll::Ready(()));
            entry.clear();
        }
    }

    #[test]
    fn dropping_drops_the_future_in_place() {
        static DROPPED: AtomicBool = AtomicBool::new(false);
        let entry = TaskEntry::<64>::new();
        entry.write_future(FlagOnDrop::new(&DROPPED));
        entry.clear();
        assert!(DROPPED.load(Relaxed));
    }

    #[test]
    fn dropping_frees_the_entry_for_the_next_write() {
        let entry = TaskEntry::<64>::new();
        entry.write_future(async {});
        entry.clear();
        entry.write_future(async {});
        entry.clear();
    }
}

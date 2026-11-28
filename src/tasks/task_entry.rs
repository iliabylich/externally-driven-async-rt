use core::{
    cell::Cell,
    future::Future,
    task::{Context, Poll, Waker, ready},
};

use crate::{claimed::Claimed, data::type_erased_inline_future::TypeErasedInlineFuture};

#[must_use]
pub(super) struct TaskEntry<const SIZE: usize> {
    future: TypeErasedInlineFuture<SIZE>,
    state: Cell<State<SIZE>>,
}

#[derive(Clone, Copy)]
enum State<const SIZE: usize> {
    Empty,
    Idle { poll: PollFn<SIZE> },
    Polling,
    Finished,
}

type PollFn<const SIZE: usize> =
    unsafe fn(&'static TypeErasedInlineFuture<SIZE>, &mut Context<'_>) -> Poll<()>;

impl<const SIZE: usize> TaskEntry<SIZE> {
    pub(super) const fn new() -> Self {
        Self {
            future: TypeErasedInlineFuture::empty(),
            state: Cell::new(State::Empty),
        }
    }

    pub(super) fn write_future<'sel, Fut>(&'static self, claimed: Claimed<'sel>, future: Fut)
    where
        Fut: Future + 'sel,
    {
        if !matches!(self.state.get(), State::Empty) {
            unreachable!("the task entry is already occupied");
        }
        self.future.write_future(claimed, future);
        self.state.set(State::Idle {
            poll: poll_future::<Fut, SIZE>,
        });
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
            State::Idle { .. } | State::Polling | State::Finished
        )
    }

    pub(super) fn poll(&'static self, waker: &Waker) -> Poll<()> {
        let poll = match self.state.replace(State::Polling) {
            State::Idle { poll } => poll,
            State::Polling => {
                unreachable!(
                    "a task can't be polled while it's being polled or after its poll panicked"
                )
            }
            stale @ (State::Empty | State::Finished) => {
                self.state.set(stale);
                return Poll::Pending;
            }
        };
        // SAFETY: `poll` comes from `write_future`, which wrote the matching `Fut` into the
        // private inline future, and only `write_future` writes into it, only when `Empty`. The
        // state is `Polling` until `poll` returns, so nothing else uses the future meanwhile.
        let polled = unsafe { poll(&self.future, &mut Context::from_waker(waker)) };
        if polled.is_pending() {
            self.state.set(State::Idle { poll });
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

/// # Safety
///
/// `future` must hold a `Fut` that nothing else uses during the call.
unsafe fn poll_future<Fut: Future, const SIZE: usize>(
    future: &'static TypeErasedInlineFuture<SIZE>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    // SAFETY: guaranteed by the caller, and the reference isn't used after this poll.
    let output = ready!(unsafe { future.future_mut::<Fut>() }.poll(cx));
    // SAFETY: the reference from `future_mut` is gone, so nothing borrows the `Fut` any more.
    unsafe { future.replace_future_with_output::<Fut>(output) };
    Poll::Ready(())
}

// SAFETY: a `TaskEntry` never leaves the crate. In the event loop every entry lives in a
// `LoopStorage`, which is only used from its loop's thread, and tests only use a static entry
// from the single test that declares it.
unsafe impl<const SIZE: usize> Sync for TaskEntry<SIZE> {}

#[cfg(test)]
mod tests {
    use core::{
        sync::atomic::{AtomicBool, Ordering::Relaxed},
        task::{Poll, Waker},
    };

    use crate::{
        tasks::TaskEntry,
        testing::{FixedFuture, FlagOnDrop, claimed_forever},
    };

    #[test]
    fn futures_up_to_its_size_fit() {
        #[repr(align(16))]
        struct Align16;

        const SIZE: usize = size_of::<FixedFuture<[u8; 100]>>();
        static BYTES: TaskEntry<SIZE> = TaskEntry::new();
        static ALIGNED: TaskEntry<SIZE> = TaskEntry::new();
        BYTES.write_future(claimed_forever(), FixedFuture::new([1u8; 100]));
        ALIGNED.write_future(claimed_forever(), FixedFuture::new((Align16, [2u8; 80])));
        for entry in [&BYTES, &ALIGNED] {
            assert_eq!(entry.poll(Waker::noop()), Poll::Ready(()));
            entry.clear();
        }
    }

    #[test]
    fn dropping_drops_the_future_in_place() {
        static ENTRY: TaskEntry<64> = TaskEntry::new();
        static DROPPED: AtomicBool = AtomicBool::new(false);
        ENTRY.write_future(claimed_forever(), FlagOnDrop::new(&DROPPED));
        ENTRY.clear();
        assert!(DROPPED.load(Relaxed));
    }

    #[test]
    fn dropping_frees_the_entry_for_the_next_write() {
        static ENTRY: TaskEntry<64> = TaskEntry::new();
        ENTRY.write_future(claimed_forever(), async {});
        ENTRY.clear();
        ENTRY.write_future(claimed_forever(), async {});
        ENTRY.clear();
    }
}

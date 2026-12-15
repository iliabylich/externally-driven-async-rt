use core::{
    cell::{Cell, UnsafeCell},
    future::Future,
    marker::PhantomData,
    mem::{DropGuard, MaybeUninit},
    pin::Pin,
    ptr::NonNull,
    task::{Context, Poll, ready},
};

use crate::assert_fits::assert_fits;

#[derive(Default)]
#[must_use]
pub(crate) struct TypeErasedInlineFuture<'s, const SIZE: usize> {
    bytes: Bytes<SIZE>,
    state: Cell<State>,
    generation: Cell<u64>,
    borrows: PhantomData<Cell<&'s ()>>,
}

pub(crate) struct OutputKey<'s, const SIZE: usize, T> {
    future: &'s TypeErasedInlineFuture<'s, SIZE>,
    generation: u64,
    output: PhantomData<fn() -> T>,
}

impl<'s, const SIZE: usize, T> OutputKey<'s, SIZE, T> {
    pub(crate) const fn future(&self) -> &'s TypeErasedInlineFuture<'s, SIZE> {
        self.future
    }

    pub(crate) fn take_output(&self) -> T {
        let future = self.future;
        if self.generation != future.generation.get() {
            unreachable!("an output key is used after its value was replaced");
        }
        let State::Output { .. } = future.state.get() else {
            unreachable!("only an output can be taken");
        };
        future.state.set(State::Empty);
        // SAFETY: this key was returned by the `write_future` that wrote the value in the bytes
        // (the generation matches, and every write changes it), and its `T` is the output type of
        // that future. The state was `Output`, so the future has finished and the bytes hold its
        // `T`. The state is `Empty` now, so it's never dropped after being moved out here.
        unsafe { future.as_ptr::<T>().read() }
    }
}

#[repr(C, align(16))]
struct Bytes<const SIZE: usize>(UnsafeCell<MaybeUninit<[u8; SIZE]>>);

impl<const SIZE: usize> Default for Bytes<SIZE> {
    fn default() -> Self {
        Self(UnsafeCell::new(MaybeUninit::uninit()))
    }
}

#[derive(Clone, Copy, Default)]
enum State {
    #[default]
    Empty,
    Future {
        poll: PollFn,
        drop: DropFn,
    },
    Polling {
        poll: PollFn,
        drop: DropFn,
    },
    Output {
        drop: DropFn,
    },
    Dropping,
}

type PollFn = unsafe fn(NonNull<()>, &Cell<State>, &mut Context<'_>) -> Poll<()>;
type DropFn = unsafe fn(NonNull<()>);

impl<'s, const SIZE: usize> TypeErasedInlineFuture<'s, SIZE> {
    pub(crate) fn write_future<Fut>(&'s self, future: Fut) -> OutputKey<'s, SIZE, Fut::Output>
    where
        Fut: Future + 's,
    {
        const {
            assert_fits::<Fut, SIZE>("a future");
            assert!(
                align_of::<Fut>() <= 16,
                "a future is aligned to more than 16 bytes"
            );

            assert_fits::<Fut::Output, SIZE>("a future's output");
            assert!(
                align_of::<Fut::Output>() <= 16,
                "a future's output is aligned to more than 16 bytes"
            );
        }
        if !matches!(self.state.get(), State::Empty) {
            unreachable!("the inline future is already occupied");
        }
        // SAFETY: `Fut` fits `bytes` and is aligned to at most their alignment (asserted above),
        // and `bytes` wraps an `UnsafeCell`, so writing through a pointer derived from `&self` is
        // allowed. The state is `Empty`, so nothing is overwritten.
        unsafe { self.as_ptr::<Fut>().write(future) };
        self.state.set(State::Future {
            poll: poll_value::<Fut>,
            drop: drop_value::<Fut>,
        });
        let Some(generation) = self.generation.get().checked_add(1) else {
            unreachable!("an inline future can't be written 2^64 times");
        };
        self.generation.set(generation);
        OutputKey {
            future: self,
            generation,
            output: PhantomData,
        }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        matches!(self.state.get(), State::Empty)
    }

    pub(crate) const fn is_future(&self) -> bool {
        matches!(self.state.get(), State::Future { .. })
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        let State::Future { poll, drop } = self.state.get() else {
            unreachable!("only a future can be polled");
        };
        self.state.set(State::Polling { poll, drop });
        let _guard = DropGuard::new(&self.state, |state| {
            if let State::Polling { poll, drop } = state.get() {
                state.set(State::Future { poll, drop });
            }
        });
        // SAFETY: `poll` was stored by `write_future` for the future in the bytes. The state is
        // `Polling` until it returns, so neither `poll` nor `clear` touches the future meanwhile.
        // Nothing in the crate moves a `TypeErasedInlineFuture` that holds a value: they live in
        // a `LoopStorage` that `EventLoop::new` mutably borrows for the rest of its life, and
        // `EventLoop`'s `drop` clears them, so pinning holds.
        unsafe { poll(self.as_ptr::<()>(), &self.state, cx) }
    }

    pub(crate) fn clear(&self) {
        let drop = match self.state.get() {
            State::Future { drop, .. } | State::Output { drop } => drop,
            State::Polling { .. } => {
                unreachable!("an inline future can't be cleared while it's being polled")
            }
            State::Empty | State::Dropping => return,
        };
        self.state.set(State::Dropping);
        // SAFETY: `drop` was stored by the write of the value that is in the bytes, and the
        // state is `Dropping` while it drops, so it's dropped exactly once. The state isn't
        // `Polling`, so nothing borrows the value. The value borrows only for `'s`, which is still
        // alive while `self` is used.
        unsafe { drop(self.as_ptr::<()>()) };
        self.state.set(State::Empty);
    }

    const fn as_ptr<T>(&self) -> NonNull<T> {
        NonNull::from_ref(&self.bytes.0).cast()
    }
}

/// # Safety
///
/// `value` must point to a pinned `Fut` that nothing else uses during the call, in the bytes of
/// the inline future whose state is `state`. `Fut::Output` must fit those bytes.
unsafe fn poll_value<Fut: Future>(
    value: NonNull<()>,
    state: &Cell<State>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    // SAFETY: guaranteed by the caller, and the reference isn't used after this poll.
    let future = unsafe { Pin::new_unchecked(value.cast::<Fut>().as_mut()) };
    let output = ready!(future.poll(cx));
    state.set(State::Dropping);
    // SAFETY: the future has finished and nothing borrows it. The state is `Dropping` while it
    // drops, so it's never dropped again, even if its drop panics.
    unsafe { value.cast::<Fut>().drop_in_place() };
    // SAFETY: `Fut::Output` fits the bytes (guaranteed by the caller), and the future that was
    // there has just been dropped.
    unsafe { value.cast::<Fut::Output>().write(output) };
    state.set(State::Output {
        drop: drop_value::<Fut::Output>,
    });
    Poll::Ready(())
}

/// # Safety
///
/// `value` must point to a `T` that is alive, not used by anything else, and never used again.
unsafe fn drop_value<T>(value: NonNull<()>) {
    // SAFETY: guaranteed by the caller.
    unsafe { value.cast::<T>().drop_in_place() };
}

#[cfg(test)]
mod tests;

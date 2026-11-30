use core::{
    cell::{Cell, UnsafeCell},
    future::Future,
    marker::PhantomData,
    mem::{DropGuard, MaybeUninit},
    pin::Pin,
    ptr::NonNull,
    task::{Context, Poll, ready},
};

#[repr(C, align(16))]
#[must_use]
pub(crate) struct TypeErasedInlineFuture<'s, const SIZE: usize> {
    bytes: UnsafeCell<MaybeUninit<[u8; SIZE]>>,
    state: Cell<State>,
    generation: Cell<u64>,
    borrows: PhantomData<Cell<&'s ()>>,
}

pub(crate) struct OutputKey<'f, 's, const SIZE: usize, T> {
    future: &'f TypeErasedInlineFuture<'s, SIZE>,
    generation: u64,
    output: PhantomData<fn() -> T>,
}

#[derive(Clone, Copy)]
enum State {
    Empty,
    Future { poll: PollFn, drop: DropFn },
    Polling { poll: PollFn, drop: DropFn },
    Output { drop: DropFn },
    Dropping,
}

type PollFn = unsafe fn(NonNull<()>, &Cell<State>, &mut Context<'_>) -> Poll<()>;
type DropFn = unsafe fn(NonNull<()>);

impl<'s, const SIZE: usize> TypeErasedInlineFuture<'s, SIZE> {
    pub(crate) const fn empty() -> Self {
        Self {
            bytes: UnsafeCell::new(MaybeUninit::uninit()),
            state: Cell::new(State::Empty),
            generation: Cell::new(0),
            borrows: PhantomData,
        }
    }

    pub(crate) fn write_future<Fut>(&self, future: Fut) -> OutputKey<'_, 's, SIZE, Fut::Output>
    where
        Fut: Future + 's,
    {
        const {
            assert_fits::<Fut, SIZE>();
            assert_fits::<Fut::Output, SIZE>();
        }
        if !matches!(self.state.get(), State::Empty) {
            unreachable!("the inline future is already occupied");
        }
        // SAFETY: `Fut` fits `bytes` and is aligned to at most their alignment (asserted above),
        // and `bytes` is an `UnsafeCell`, so writing through a pointer derived from `&self` is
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

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        let State::Future { poll, drop } = self.state.get() else {
            unreachable!("only a future can be polled");
        };
        self.state.set(State::Polling { poll, drop });
        let _guard = DropGuard::new(&self.state, |state: &Cell<State>| {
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

    pub(crate) fn take_output<T>(&self, key: &OutputKey<'_, 's, SIZE, T>) -> T {
        if !core::ptr::eq(key.future, self) || key.generation != self.generation.get() {
            unreachable!("an output key is used on a value it wasn't made for");
        }
        let State::Output { .. } = self.state.get() else {
            unreachable!("only an output can be taken");
        };
        self.state.set(State::Empty);
        // SAFETY: `key` was returned by the `write_future` that wrote the value in the bytes (the
        // generation matches, and every write changes it), and its `T` is the output type of that
        // future. The state was `Output`, so the future has finished and the bytes hold its `T`.
        // The state is `Empty` now, so it's never dropped after being moved out here.
        unsafe { self.as_ptr::<T>().read() }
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
        NonNull::from_ref(&self.bytes).cast()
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
    unsafe { core::ptr::drop_in_place(value.cast::<Fut>().as_ptr()) };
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
    unsafe { core::ptr::drop_in_place(value.cast::<T>().as_ptr()) };
}

const fn assert_fits<T, const SIZE: usize>() {
    let (message, len) = too_big_message(size_of::<T>(), SIZE);
    let Some((message, _)) = message.split_at_checked(len) else {
        unreachable!()
    };
    let Ok(message) = core::str::from_utf8(message) else {
        unreachable!()
    };
    assert!(size_of::<T>() <= SIZE, "{}", message);
    assert!(
        align_of::<T>() <= 16,
        "a future or its output is aligned to more than 16 bytes"
    );
}

const fn too_big_message(size: usize, limit: usize) -> ([u8; 128], usize) {
    let mut message = [0; 128];
    let mut len = push_bytes(&mut message, 0, b"a future or its output of ");
    len = push_usize(&mut message, len, size);
    len = push_bytes(&mut message, len, b" bytes doesn't fit ");
    len = push_usize(&mut message, len, limit);
    len = push_bytes(&mut message, len, b" bytes");
    (message, len)
}

const fn push_usize(message: &mut [u8; 128], len: usize, mut n: usize) -> usize {
    let mut digits = [0; 20];
    let mut start = digits.len();
    loop {
        start = start.wrapping_sub(1);
        let Some((_, [digit, ..])) = digits.split_at_mut_checked(start) else {
            unreachable!()
        };
        let Some((_, [ascii, ..])) = b"0123456789".split_at_checked(n % 10) else {
            unreachable!()
        };
        *digit = *ascii;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    let Some((_, digits)) = digits.split_at_checked(start) else {
        unreachable!()
    };
    push_bytes(message, len, digits)
}

const fn push_bytes(message: &mut [u8; 128], mut len: usize, mut bytes: &[u8]) -> usize {
    while let [byte, rest @ ..] = bytes {
        let Some((_, [slot, ..])) = message.split_at_mut_checked(len) else {
            unreachable!()
        };
        *slot = *byte;
        len = len.wrapping_add(1);
        bytes = rest;
    }
    len
}

#[cfg(test)]
mod tests;

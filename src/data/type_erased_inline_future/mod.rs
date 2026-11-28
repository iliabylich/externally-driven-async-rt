use core::{
    cell::{Cell, UnsafeCell},
    future::Future,
    marker::PhantomData,
    mem::MaybeUninit,
    pin::Pin,
    ptr::NonNull,
};

#[repr(C, align(16))]
#[must_use]
pub(crate) struct TypeErasedInlineFuture<'s, const SIZE: usize> {
    bytes: UnsafeCell<MaybeUninit<[u8; SIZE]>>,
    state: Cell<State>,
    borrows: PhantomData<Cell<&'s ()>>,
}

#[derive(Clone, Copy)]
enum State {
    Empty,
    Future { drop: DropFn },
    Output { drop: DropFn },
    Dropping,
}

type DropFn = unsafe fn(NonNull<()>);

impl<'s, const SIZE: usize> TypeErasedInlineFuture<'s, SIZE> {
    pub(crate) const fn empty() -> Self {
        Self {
            bytes: UnsafeCell::new(MaybeUninit::uninit()),
            state: Cell::new(State::Empty),
            borrows: PhantomData,
        }
    }

    pub(crate) fn write_future<Fut>(&self, future: Fut)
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
            drop: drop_value::<Fut>,
        });
    }

    /// # Safety
    ///
    /// The inline future must hold a `Fut`, and the returned reference must be the only one to it
    /// and must not be used after `replace_future_with_output` or `clear` is called.
    pub(crate) unsafe fn future_mut<'f, Fut: Future>(&self) -> Pin<&'f mut Fut> {
        let State::Future { .. } = self.state.get() else {
            unreachable!("only a future can be polled");
        };
        // SAFETY: the caller guarantees that the bytes hold a `Fut` and that nothing else uses
        // it. Nothing in the crate moves a `TypeErasedInlineFuture` that holds a value: they live
        // in a `LoopStorage` that `EventLoop::new` mutably borrows for the rest of its life, and
        // `EventLoop`'s `drop` clears them, so pinning holds.
        unsafe { Pin::new_unchecked(self.as_ptr::<Fut>().as_mut()) }
    }

    /// # Safety
    ///
    /// The inline future must hold a `Fut` that nothing borrows.
    pub(crate) unsafe fn replace_future_with_output<Fut: Future>(&self, output: Fut::Output) {
        let State::Future { drop } = self.state.replace(State::Dropping) else {
            unreachable!("only a future can be replaced with its output");
        };
        // SAFETY: `drop` was stored by `write_future` for the future in the bytes, which nothing
        // borrows (guaranteed by the caller). The state is `Dropping` while it drops, so it's
        // never dropped again, even if its drop panics.
        unsafe { drop(self.as_ptr::<()>()) };
        // SAFETY: `Fut::Output` fits `bytes` (asserted by `write_future`), and the future that
        // was there has just been dropped.
        unsafe { self.as_ptr::<Fut::Output>().write(output) };
        self.state.set(State::Output {
            drop: drop_value::<Fut::Output>,
        });
    }

    /// # Safety
    ///
    /// The inline future must hold an output of type `T`.
    pub(crate) unsafe fn take_output<T>(&self) -> T {
        let State::Output { .. } = self.state.get() else {
            unreachable!("only an output can be taken");
        };
        self.state.set(State::Empty);
        // SAFETY: the caller guarantees that the bytes hold a `T`. The state is `Empty` now, so
        // it's never dropped after being moved out here.
        unsafe { self.as_ptr::<T>().read() }
    }

    pub(crate) fn clear(&self) {
        let (State::Future { drop } | State::Output { drop }) = self.state.get() else {
            return;
        };
        self.state.set(State::Dropping);
        // SAFETY: `drop` was stored by the write of the value that is in the bytes, and the
        // state is `Dropping` while it drops, so it's dropped exactly once. A reference from
        // `future_mut` is never used after `clear` (its contract). The value borrows only for
        // `'s`, which is still alive while `self` is used.
        unsafe { drop(self.as_ptr::<()>()) };
        self.state.set(State::Empty);
    }

    const fn as_ptr<T>(&self) -> NonNull<T> {
        NonNull::from_ref(&self.bytes).cast()
    }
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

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

impl<'f, 's, const SIZE: usize, T> OutputKey<'f, 's, SIZE, T> {
    pub(crate) const fn future(&self) -> &'f TypeErasedInlineFuture<'s, SIZE> {
        self.future
    }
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

struct ConstBuffer<T, const SIZE: usize> {
    buf: [u8; 128],
    len: usize,
    _marker: PhantomData<T>,
}

impl<T, const SIZE: usize> ConstBuffer<T, SIZE> {
    const fn new(what: &str) -> Self {
        let mut this = Self {
            buf: [0; _],
            len: 0,
            _marker: PhantomData,
        };
        this.append_bytes(what.as_bytes());

        this
    }

    const fn append_bytes(&mut self, mut bytes: &[u8]) {
        while let [byte, rest @ ..] = bytes {
            self.buf[self.len] = *byte;
            self.len = self.len.wrapping_add(1);
            bytes = rest;
        }
    }

    const fn append_usize(&mut self, mut n: usize) {
        let mut digits = [0; 20];
        let mut start = digits.len();
        loop {
            start = start.wrapping_sub(1);
            digits[start] = b"0123456789"[n % 10];
            n /= 10;
            if n == 0 {
                break;
            }
        }
        let (_, digits) = digits.split_at(start);
        self.append_bytes(digits);
    }

    const fn write(&mut self) {
        self.append_bytes(b" of ");
        self.append_usize(size_of::<T>());
        self.append_bytes(b" bytes doesn't fit ");
        self.append_usize(SIZE);
        self.append_bytes(b" bytes");
    }

    const fn as_str(&self) -> &str {
        let (message, _) = self.buf.split_at(self.len);
        let Ok(message) = core::str::from_utf8(message) else {
            unreachable!()
        };
        message
    }
}

const fn assert_fits<T, const SIZE: usize>(what: &str) {
    let mut buf = ConstBuffer::<T, SIZE>::new(what);
    buf.write();
    assert!(size_of::<T>() <= SIZE, "{}", buf.as_str());
}

#[cfg(test)]
mod tests;

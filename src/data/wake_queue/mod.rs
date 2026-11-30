use core::{
    mem::offset_of,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{RawWaker, RawWakerVTable, Waker},
};

use super::queue::{Popped, Queue};
use crate::data::u32_to_usize;

// SAFETY: matches `pthread_t pthread_self(void)` from libc, where `pthread_t` is a pointer on
// macOS (an `unsigned long` on Linux), both `usize`-sized; it has no preconditions.
#[link(name = "c")]
unsafe extern "C" {
    safe fn pthread_self() -> usize;
}

const UNCLAIMED: usize = 0;

#[repr(C)]
#[must_use]
pub(crate) struct WakeQueue<const N: usize> {
    owner: AtomicUsize,
    queue: Queue<N>,
    idxs: [u32; N],
    root_idx: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum Woken {
    Root,
    Task(u32),
}

impl<const N: usize> WakeQueue<N> {
    pub(crate) const fn new() -> Self {
        const {
            assert!(N > 0, "wake queue capacity must not be zero");
            assert!(
                offset_of!(Self, root_idx)
                    == offset_of!(Self, idxs).wrapping_add(size_of::<[u32; N]>()),
                "the root idx must directly follow the task idxs"
            );
        }
        let mut idxs = [0; N];
        let mut rest: &mut [u32] = &mut idxs;
        let mut idx: u32 = 0;
        while let [first, tail @ ..] = rest {
            *first = idx;
            idx = idx.wrapping_add(1);
            rest = tail;
        }
        Self {
            owner: AtomicUsize::new(UNCLAIMED),
            queue: Queue::new(),
            idxs,
            root_idx: idx,
        }
    }

    pub(crate) fn claim(&self) {
        self.owner.store(pthread_self(), Relaxed);
    }

    pub(crate) fn waker(&self, idx: u32) -> Waker {
        self.assert_claimed();
        let idx = u32_to_usize(idx);
        if idx >= N {
            unreachable!("slot {idx} is out of bounds");
        }
        let ptr = core::ptr::from_ref(self)
            .wrapping_byte_add(offset_of!(Self, idxs))
            .cast::<u32>()
            .wrapping_add(idx);
        // SAFETY: the vtable functions below uphold the `RawWaker` contract for a pointer to a
        // task idx of a claimed queue, derived from a pointer to the whole queue. The caller of
        // `EventLoop::new` guarantees that the waker is dropped before the queue moves or is
        // dropped.
        // The waker may be woken on any thread: `wake` only reads `idxs`, `root_idx` (which never
        // change after `new`) and the atomic `owner`, and panics on any other thread before it
        // touches the `Cell`s of `queue`.
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), vtable::<N>())) }
    }

    pub(crate) fn root_waker(&self) -> Waker {
        self.assert_claimed();
        let ptr = core::ptr::from_ref(self)
            .wrapping_byte_add(offset_of!(Self, root_idx))
            .cast::<u32>();
        // SAFETY: the vtable functions below uphold the `RawWaker` contract for a pointer to the
        // root idx of a claimed queue, derived from a pointer to the whole queue. The caller of
        // `EventLoop::new` guarantees that the waker is dropped before the queue moves or is
        // dropped.
        // The waker may be woken on any thread: `wake` only reads `idxs`, `root_idx` (which never
        // change after `new`) and the atomic `owner`, and panics on any other thread before it
        // touches the `Cell`s of `queue`.
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), vtable::<N>())) }
    }

    fn assert_claimed(&self) {
        if self.owner.load(Relaxed) == UNCLAIMED {
            unreachable!("an unclaimed queue can't create wakers");
        }
    }

    pub(crate) fn push(&self, idx: u32) {
        self.queue.push(idx);
    }

    pub(crate) fn push_root(&self) {
        self.queue.push_extra();
    }

    pub(crate) fn pop(&self) -> Option<Woken> {
        match self.queue.pop() {
            None => None,
            Some(Popped::Extra) => Some(Woken::Root),
            Some(Popped::Slot(idx)) => Some(Woken::Task(idx)),
        }
    }
}

fn vtable<const N: usize>() -> &'static RawWakerVTable {
    const { &RawWakerVTable::new(clone::<N>, wake::<N>, wake::<N>, drop_waker) }
}

fn clone<const N: usize>(ptr: *const ()) -> RawWaker {
    RawWaker::new(ptr, vtable::<N>())
}

unsafe fn wake<const N: usize>(ptr: *const ()) {
    let ptr = ptr.cast::<u32>();
    // SAFETY: `ptr` comes from `WakeQueue::waker` or `WakeQueue::root_waker`: it points to
    // `idxs[idx]`, which holds `idx`, or to `root_idx`, which holds `N` and directly follows
    // `idxs` (asserted in `new`), of a claimed queue that is still alive (guaranteed by the
    // caller of `EventLoop::new`), and carries the provenance of the whole queue, so stepping back by `idx` idxs and by the offset of `idxs` lands on that queue.
    let (idx, queue) = unsafe {
        let idx = *ptr;
        let queue = ptr
            .sub(u32_to_usize(idx))
            .byte_sub(offset_of!(WakeQueue<N>, idxs))
            .cast::<WakeQueue<N>>();
        (idx, &*queue)
    };
    assert_eq!(
        queue.owner.load(Relaxed),
        pthread_self(),
        "a Waker must only be woken on the thread of its EventLoop"
    );
    if idx == queue.root_idx {
        queue.push_root();
    } else {
        queue.push(idx);
    }
}

const fn drop_waker(_: *const ()) {}

#[cfg(test)]
mod tests;

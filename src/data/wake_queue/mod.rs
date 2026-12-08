use core::{
    mem::offset_of,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{RawWaker, RawWakerVTable, Waker},
};

use super::queue::{Popped, Queue};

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
    idxs: [usize; N],
    root_idx: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum WakeTaskId {
    Root,
    Task(usize),
}

impl<const N: usize> WakeQueue<N> {
    pub(crate) const fn new() -> Self {
        const {
            assert!(N > 0, "wake queue capacity must not be zero");
            assert!(
                offset_of!(Self, root_idx)
                    == offset_of!(Self, idxs).wrapping_add(size_of::<[usize; N]>()),
                "the root idx must directly follow the task idxs"
            );
        }
        let mut idxs = [0; N];
        let mut idx: usize = 0;
        while idx < N {
            idxs[idx] = idx;
            idx = idx.wrapping_add(1);
        }
        Self {
            owner: AtomicUsize::new(UNCLAIMED),
            queue: Queue::new(),
            idxs,
            root_idx: N,
        }
    }

    pub(crate) fn claim(&self) {
        self.owner.store(pthread_self(), Relaxed);
    }

    pub(crate) fn waker(&self, id: WakeTaskId) -> Waker {
        self.assert_claimed();
        let idx = match id {
            WakeTaskId::Root => N,
            WakeTaskId::Task(idx) => {
                if idx >= N {
                    unreachable!("slot {idx} is out of bounds");
                }
                idx
            }
        };
        let ptr = core::ptr::from_ref(self)
            .wrapping_byte_add(offset_of!(Self, idxs))
            .cast::<usize>()
            .wrapping_add(idx);
        // SAFETY: the vtable functions below uphold the `RawWaker` contract for a pointer to a
        // task idx of a claimed queue, or to the root idx that directly follows them, derived from
        // a pointer to the whole queue. The caller of `EventLoop::new` guarantees that the waker
        // is dropped before the queue moves or is dropped.
        // The waker may be woken on any thread: `wake` only reads `idxs`, `root_idx` (which never
        // change after `new`) and the atomic `owner`, and panics on any other thread before it
        // touches `queue`.
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), QueueWaker::<N>::VTABLE)) }
    }

    fn assert_claimed(&self) {
        if self.owner.load(Relaxed) == UNCLAIMED {
            unreachable!("an unclaimed queue can't create wakers");
        }
    }

    pub(crate) fn push(&self, id: WakeTaskId) {
        match id {
            WakeTaskId::Root => self.queue.push_extra(),
            WakeTaskId::Task(idx) => self.queue.push(idx),
        }
    }

    pub(crate) fn pop(&self) -> Option<WakeTaskId> {
        match self.queue.pop()? {
            Popped::Extra => Some(WakeTaskId::Root),
            Popped::Slot(idx) => Some(WakeTaskId::Task(idx)),
        }
    }
}

struct QueueWaker<const N: usize>;

impl<const N: usize> QueueWaker<N> {
    const VTABLE: &'static RawWakerVTable =
        &RawWakerVTable::new(Self::clone, Self::wake, Self::wake, Self::drop_waker);

    const fn clone(ptr: *const ()) -> RawWaker {
        RawWaker::new(ptr, Self::VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        let ptr = ptr.cast::<usize>();
        // SAFETY: `ptr` comes from `WakeQueue::waker`: it points to `idxs[idx]`, which holds `idx`, or to `root_idx`, which holds `N` and directly follows
        // `idxs` (asserted in `new`), of a claimed queue that is still alive (guaranteed by the
        // caller of `EventLoop::new`), and carries the provenance of the whole queue, so stepping back by `idx` idxs and by the offset of `idxs` lands on that queue.
        let (idx, queue) = unsafe {
            let idx = *ptr;
            let queue = ptr
                .sub(idx)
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
            queue.push(WakeTaskId::Root);
        } else {
            queue.push(WakeTaskId::Task(idx));
        }
    }

    const fn drop_waker(_: *const ()) {}
}

#[cfg(test)]
mod tests;

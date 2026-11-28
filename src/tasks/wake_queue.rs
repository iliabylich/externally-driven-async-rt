use core::{
    mem::offset_of,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{RawWaker, RawWakerVTable, Waker},
};

use crate::{
    conversions::u32_to_usize,
    data::queue::{Popped, Queue},
    sys::ThreadId,
};

const UNCLAIMED: usize = 0;

#[repr(C)]
#[must_use]
pub(super) struct WakeQueue<const N: usize> {
    owner: AtomicUsize,
    queue: Queue<N>,
    idxs: [u32; N],
    root_idx: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(super) enum Woken {
    Root,
    Task(u32),
}

#[must_use]
pub(crate) struct RootSlot(());

impl RootSlot {
    const fn new() -> Self {
        Self(())
    }
}

impl<const N: usize> WakeQueue<N> {
    pub(super) const fn new() -> Self {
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

    /// # Safety
    ///
    /// Every waker created by the queue must be dropped before the queue is moved or dropped.
    pub(super) unsafe fn claim(&self) -> Option<RootSlot> {
        self.owner
            .compare_exchange(UNCLAIMED, ThreadId::current().to_raw(), Relaxed, Relaxed)
            .ok()
            .map(|_| RootSlot::new())
    }

    pub(super) fn waker(&self, idx: u32) -> Waker {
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
        // task idx of a claimed queue, derived from a pointer to the whole queue. Whoever claimed
        // the queue guarantees that the waker is dropped before the queue moves or is dropped.
        // The waker may be woken on any thread: `wake` only reads `idxs`, `root_idx` (which never
        // change after `new`) and the atomic `owner`, and panics on any other thread before it
        // touches the `Cell`s of `queue`.
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), vtable::<N>())) }
    }

    pub(super) fn root_waker(&self) -> Waker {
        self.assert_claimed();
        let ptr = core::ptr::from_ref(self)
            .wrapping_byte_add(offset_of!(Self, root_idx))
            .cast::<u32>();
        // SAFETY: the vtable functions below uphold the `RawWaker` contract for a pointer to the
        // root idx of a claimed queue, derived from a pointer to the whole queue. Whoever claimed
        // the queue guarantees that the waker is dropped before the queue moves or is dropped.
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

    pub(super) fn push(&self, idx: u32) {
        self.queue.push(idx);
    }

    pub(super) fn push_root(&self) {
        self.queue.push_extra();
    }

    pub(super) fn pop(&self) -> Option<Woken> {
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
    // `idxs` (asserted in `new`), of a claimed queue that is still alive (guaranteed by whoever
    // claimed it), and carries the provenance of the whole queue, so stepping back by `idx` idxs and by the offset of `idxs` lands on that queue.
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
        ThreadId::current().to_raw(),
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
mod tests {
    use super::{WakeQueue, Woken};
    use crate::testing::assert_yields;

    #[test]
    fn waking_pushes_the_slot() {
        let q = &WakeQueue::<2>::new();
        // SAFETY: the test's wakers are declared after `q`, so they are dropped before it.
        assert!(unsafe { q.claim() }.is_some());
        let waker = q.waker(1);
        waker.wake_by_ref();
        assert_yields!(core::iter::from_fn(|| q.pop()), [Woken::Task(1)]);
        let clone = waker.clone();
        drop(waker);
        clone.wake();
        assert_yields!(core::iter::from_fn(|| q.pop()), [Woken::Task(1)]);
    }

    #[test]
    fn duplicate_wakes_queue_the_slot_once() {
        let q = &WakeQueue::<2>::new();
        // SAFETY: the test's wakers are declared after `q`, so they are dropped before it.
        assert!(unsafe { q.claim() }.is_some());
        let waker = q.waker(0);
        waker.wake_by_ref();
        waker.wake_by_ref();
        waker.wake();
        assert_yields!(core::iter::from_fn(|| q.pop()), [Woken::Task(0)]);
    }

    #[test]
    fn waking_after_the_queue_was_mutated() {
        let q = &WakeQueue::<2>::new();
        // SAFETY: the test's wakers are declared after `q`, so they are dropped before it.
        assert!(unsafe { q.claim() }.is_some());
        let waker = q.waker(0);
        q.push(1);
        waker.wake_by_ref();
        assert_eq!(q.pop(), Some(Woken::Task(1)));
        waker.wake();
        assert_yields!(core::iter::from_fn(|| q.pop()), [Woken::Task(0)]);
    }

    #[test]
    fn dropping_does_not_wake() {
        let q = &WakeQueue::<2>::new();
        // SAFETY: the test's wakers are declared after `q`, so they are dropped before it.
        assert!(unsafe { q.claim() }.is_some());
        let waker = q.waker(0);
        drop(waker.clone());
        drop(waker);
        assert_eq!(q.pop(), None);
    }

    #[test]
    fn claiming_twice_fails() {
        let queue = WakeQueue::<1>::new();
        // SAFETY: the test creates no wakers.
        unsafe {
            assert!(queue.claim().is_some());
            assert!(queue.claim().is_none());
        }
    }

    #[test]
    fn waking_the_root_queues_it_in_order() {
        let q = &WakeQueue::<2>::new();
        // SAFETY: the test's wakers are declared after `q`, so they are dropped before it.
        assert!(unsafe { q.claim() }.is_some());
        let root = q.root_waker();
        q.push(1);
        root.wake_by_ref();
        q.push(0);
        let clone = root.clone();
        drop(root);
        clone.wake();
        assert_yields!(
            core::iter::from_fn(|| q.pop()),
            [Woken::Task(1), Woken::Root, Woken::Task(0)]
        );
    }
}

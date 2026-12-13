use core::{
    cell::Cell,
    ptr,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{RawWaker, RawWakerVTable, Waker},
};

use super::{
    blob::Blob,
    queue::{Popped, Queue},
};
use crate::BlobTooSmallError;

// SAFETY: matches `pthread_t pthread_self(void)` from libc, where `pthread_t` is a pointer on
// macOS (an `unsigned long` on Linux), both `usize`-sized; it has no preconditions.
#[link(name = "c")]
unsafe extern "C" {
    safe fn pthread_self() -> usize;
}

const UNCLAIMED: usize = 0;

type BackPointer<'b> = Cell<Option<&'b WakeQueue<'b>>>;

#[must_use]
pub(crate) struct WakeQueue<'b> {
    owner: AtomicUsize,
    queue: Queue<'b>,
    back_pointers: &'b [BackPointer<'b>],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum WakeTaskId {
    Root,
    Task(usize),
}

impl<'b> WakeQueue<'b> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(Queue::required_size(capacity))
            .saturating_add(Blob::required_size::<BackPointer<'b>>(
                capacity.saturating_add(1),
            ))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let queue = Queue::new(capacity, blob)?;
        let Some(len) = capacity.checked_add(1) else {
            unreachable!(
                "the blob fits {capacity} queue links, so there are fewer than usize::MAX"
            );
        };
        let back_pointers = blob.alloc::<BackPointer>(len)?;
        let wake_queue = Self {
            owner: AtomicUsize::new(UNCLAIMED),
            queue,
            back_pointers,
        };
        Ok(wake_queue)
    }

    pub(crate) fn claim(&'b self) {
        for back_pointer in self.back_pointers {
            back_pointer.set(Some(self));
        }
        self.owner.store(pthread_self(), Relaxed);
    }

    const fn root_idx(&self) -> usize {
        self.back_pointers.len().wrapping_sub(1)
    }

    pub(crate) fn waker(&self, id: WakeTaskId) -> Waker {
        self.assert_claimed();
        let idx = match id {
            WakeTaskId::Root => self.root_idx(),
            WakeTaskId::Task(idx) => {
                if idx >= self.root_idx() {
                    unreachable!("slot {idx} is out of bounds");
                }
                idx
            }
        };
        let ptr = ptr::from_ref(&self.back_pointers[idx]);
        // SAFETY: the vtable functions below uphold the `RawWaker` contract for a pointer to a
        // back pointer of a claimed queue. The caller of `EventLoop::new` guarantees that the
        // waker is dropped before the queue moves or is dropped.
        // The waker may be woken on any thread: `wake` only reads the back pointers (which never
        // change after `claim`, and every waker is created after it) and the atomic `owner`, and
        // panics on any other thread before it touches `queue`.
        unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), QueueWaker::VTABLE)) }
    }

    fn assert_claimed(&self) {
        if self.owner.load(Relaxed) == UNCLAIMED {
            unreachable!("an unclaimed queue can't create wakers");
        }
    }

    fn idx_of(&self, back_pointer: *const BackPointer<'b>) -> usize {
        let offset = back_pointer
            .addr()
            .wrapping_sub(self.back_pointers.as_ptr().addr());
        let Some(idx) = offset.checked_div(size_of::<BackPointer<'b>>()) else {
            unreachable!("a back pointer is not zero-sized");
        };
        idx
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

struct QueueWaker;

impl QueueWaker {
    const VTABLE: &'static RawWakerVTable =
        &RawWakerVTable::new(Self::clone, Self::wake, Self::wake, Self::drop_waker);

    const fn clone(ptr: *const ()) -> RawWaker {
        RawWaker::new(ptr, Self::VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        let ptr = ptr.cast::<BackPointer<'_>>();
        // SAFETY: `ptr` comes from `WakeQueue::waker`: it points to a back pointer of a claimed
        // queue that is still alive (guaranteed by the caller of `EventLoop::new`), which was
        // written in `claim`, before the waker was created, and is never written again.
        let Some(queue) = (unsafe { (*ptr).get() }) else {
            unreachable!("a waker of an unclaimed queue");
        };
        assert_eq!(
            queue.owner.load(Relaxed),
            pthread_self(),
            "a Waker must only be woken on the thread of its EventLoop"
        );
        let idx = queue.idx_of(ptr);
        if idx == queue.root_idx() {
            queue.push(WakeTaskId::Root);
        } else {
            queue.push(WakeTaskId::Task(idx));
        }
    }

    const fn drop_waker(_: *const ()) {}
}

#[cfg(test)]
mod tests;

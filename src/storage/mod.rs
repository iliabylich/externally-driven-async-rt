use crate::{
    claimed::Claimed,
    context::Context,
    data::ring_buffer::RingBuffer,
    io::IoWaiters,
    notify::Notification,
    selector::Selector,
    tasks::{RootSlot, Tasks},
    time::{Instant, Timers},
};

/// The main pre-allocated storage that [`EventLoop`](crate::EventLoop) needs.
///
/// A storage can be used by only one [`EventLoop`](crate::EventLoop) ever.
#[must_use]
pub struct LoopStorage<
    E,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> {
    pub(crate) timers: Timers<TIMERS>,
    pub(crate) io_waiters: IoWaiters<FDS>,
    pub(crate) tasks: Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    pub(crate) notification: Notification,
    pub(crate) events: RingBuffer<E, EVENTS>,
    selector: Option<Selector>,
}

impl<
    E,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> LoopStorage<E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    /// Constructor of an empty storage.
    pub const fn new() -> Self {
        Self::with_clock(Instant::now)
    }

    pub(crate) const fn with_clock(now: fn() -> Instant) -> Self {
        Self {
            timers: Timers::new(now),
            io_waiters: IoWaiters::new(),
            tasks: Tasks::new(),
            notification: Notification::new(),
            events: RingBuffer::new(),
            selector: None,
        }
    }

    /// # Safety
    ///
    /// Every waker created by the returned context's tasks must be dropped before the storage is
    /// moved or dropped, and every task must be dropped before `'sel` ends and before the storage
    /// is moved or dropped.
    pub(crate) unsafe fn claim<'sel>(
        &'sel mut self,
        selector: Selector,
    ) -> Option<(
        Context<'sel, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        RootSlot,
    )> {
        if self.selector.is_some() {
            return None;
        }
        self.selector = Some(selector);
        let storage: &'sel Self = self;
        let Some(selector) = &storage.selector else {
            unreachable!("the selector has just been stored");
        };
        // SAFETY: guaranteed by the caller.
        let Some(root) = (unsafe { storage.tasks.claim() }) else {
            unreachable!("the tasks are claimed only together with the selector");
        };
        let ctx = Context {
            storage,
            selector,
            // SAFETY: the storage had no selector, so this is its first claim and these tasks
            // belong to this claim alone, and the caller guarantees that they are all
            // dropped before `'sel` ends and before the storage is moved or dropped.
            claimed: unsafe { Claimed::new() },
        };
        Some((ctx, root))
    }
}

#[cfg(test)]
mod tests;

use crate::{
    context::Context,
    data::ring_buffer::RingBuffer,
    io::IoWaiters,
    notify::Notification,
    selector::Selector,
    tasks::Tasks,
    time::{Instant, Timers},
};

/// The main pre-allocated storage that [`EventLoop`](crate::EventLoop) needs.
///
/// A storage can be used by only one [`EventLoop`](crate::EventLoop) ever.
#[must_use]
pub struct LoopStorage<
    's,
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
    pub(crate) tasks: Tasks<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    pub(crate) notification: Notification,
    pub(crate) events: RingBuffer<E, EVENTS>,
    selector: Option<Selector>,
}

impl<
    's,
    E,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> LoopStorage<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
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

    pub(crate) fn claim(
        &'s mut self,
        selector: Selector,
    ) -> Option<Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>> {
        if self.selector.is_some() {
            return None;
        }
        self.selector = Some(selector);
        let storage: &'s Self = self;
        let Some(selector) = &storage.selector else {
            unreachable!("the selector has just been stored");
        };
        if !storage.tasks.claim() {
            unreachable!("the tasks are claimed only together with the selector");
        }
        Some(Context { storage, selector })
    }
}

#[cfg(test)]
mod tests;

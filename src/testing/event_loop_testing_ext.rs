use core::task::Poll;

use crate::{Context, EventLoop, EventLoopError, LoopStorage, testing::FdTestingExt};

pub(crate) trait EventLoopTestingExt<
    's,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
>: Sized
{
    fn new_local<F, Fut>(
        storage: &'s mut LoopStorage<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        f: F,
    ) -> Result<Self, EventLoopError>
    where
        F: FnOnce(Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>) -> Fut,
        Fut: Future<Output = ()> + 's;

    fn run_until_events<const N: usize>(&mut self) -> [E; N];
}

impl<
    's,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> EventLoopTestingExt<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
    for EventLoop<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn new_local<F, Fut>(
        storage: &'s mut LoopStorage<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        f: F,
    ) -> Result<Self, EventLoopError>
    where
        F: FnOnce(Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>) -> Fut,
        Fut: Future<Output = ()> + 's,
    {
        // SAFETY: this constructor exists only in tests, and every test drops the loop before its
        // storage, never leaks it, and lets no waker outlive the storage.
        unsafe { Self::new(storage, f) }
    }

    fn run_until_events<const N: usize>(&mut self) -> [E; N] {
        core::array::from_fn(|_| {
            loop {
                if let Some(event) = self.events().next() {
                    return event;
                }
                assert!(
                    self.wait_readable_blocking(2000),
                    "the loop never became ready"
                );
                assert_eq!(self.drain_events_without_blocking(), Ok(Poll::Pending));
            }
        })
    }
}

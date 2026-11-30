use core::task::Poll;

use crate::{EventLoop, testing::FdTestingExt};

pub(super) trait EventLoopExt {
    fn run_until_root_finishes(&mut self);
}

impl<
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> EventLoopExt for EventLoop<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn run_until_root_finishes(&mut self) {
        loop {
            assert!(
                self.wait_readable_blocking(2000),
                "the loop never became ready"
            );
            match self.drain_events_without_blocking() {
                Ok(Poll::Pending) => {}
                Ok(Poll::Ready(())) => return,
                Err(err) => panic!("{err}"),
            }
        }
    }
}

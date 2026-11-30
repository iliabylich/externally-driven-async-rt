use externally_driven_async_rt::{Context, EventLoop, EventLoopError, LoopStorage};

pub type Event = u32;
pub const EVENTS: usize = 4;
pub const TASKS: usize = 4;
pub const TASK_SIZE: usize = 1024;
pub const ROOT_TASK_SIZE: usize = 4096;
pub const TIMERS: usize = 4;
pub const FDS: usize = 4;

pub type Storage<'s> =
    LoopStorage<'s, Event, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>;
pub type Loop<'s, R = ()> =
    EventLoop<'s, Event, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS, R>;
pub type LoopContext<'s> =
    Context<'s, Event, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>;

/// # Errors
///
/// Returns the error of [`EventLoop::new`].
pub fn new_local_event_loop<'s, R, F, Fut>(
    storage: &'s mut Storage<'s>,
    f: F,
) -> Result<Loop<'s, R>, EventLoopError>
where
    F: FnOnce(LoopContext<'s>) -> Fut,
    Fut: Future<Output = R> + 's,
{
    // SAFETY: this constructor exists only in tests, and every test drops the loop before its
    // storage, never leaks it, and lets no waker outlive the storage.
    unsafe { EventLoop::new(storage, f) }
}

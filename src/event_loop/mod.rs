mod error;

use core::{task::Poll, time::Duration};

use rustix::fd::{AsFd, BorrowedFd};

pub use self::error::EventLoopError;

use crate::{
    context::Context,
    selector::{EVENTS_PER_CALL, Selector, SelectorEvent},
    storage::LoopStorage,
    tasks::Ran,
};

/// The main type, an event loop.
#[must_use]
pub struct EventLoop<
    'sel,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> {
    pub(crate) ctx: Context<'sel, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
    state: LoopState,
}

enum LoopState {
    Running,
    Finished,
    Poisoned,
}

impl<
    'sel,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> EventLoop<'sel, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    /// Creates an event loop and polls given future, along with every task it wakes, until no
    /// task is woken.
    ///
    /// The future must fit `ROOT_TASK_SIZE` bytes and be aligned to at most 16 bytes, otherwise
    /// the program doesn't compile.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. `storage` has already been used by another event loop, `f` isn't called then
    /// 2. epoll/kqueue returned an error during initial poll
    /// 3. given future completed during initial poll.
    ///
    /// # Safety
    ///
    /// 1. Every [`Waker`](core::task::Waker) handed to the loop's futures must be dropped before
    ///    `storage` is moved or dropped.
    /// 2. The returned event loop must be dropped, not leaked (e.g. with [`core::mem::forget`]).
    pub unsafe fn new<F, Fut>(
        storage: &'sel mut LoopStorage<E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        selector: &'sel mut Selector,
        f: F,
    ) -> Result<Self, EventLoopError>
    where
        F: FnOnce(Context<'sel, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>) -> Fut,
        Fut: Future<Output = ()> + 'sel,
    {
        let storage: &'sel LoopStorage<E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS> =
            storage;
        // SAFETY: the caller guarantees that every waker is dropped before `storage` is moved or
        // dropped. The caller also guarantees that the returned event loop is dropped, and its
        // `drop` drops every task. The borrow checker makes that happen before `'sel` ends, and
        // `storage` stays borrowed until then, so it isn't moved or dropped earlier.
        let (ctx, root) =
            unsafe { storage.claim(selector) }.ok_or(EventLoopError::StorageAlreadyUsed)?;
        let event_loop = Self {
            ctx,
            state: LoopState::Running,
        };
        ctx.storage.tasks.spawn_root(root, ctx.claimed, f(ctx));
        if ctx.storage.tasks.run_ready() == Ran::RootFinished {
            return Err(EventLoopError::RootFinished);
        }
        event_loop.flush()?;
        Ok(event_loop)
    }

    /// Drains all events from the underlying `epollfd` or `kqueuefd`,
    /// polls woken futures until none is woken,
    /// re-arms the epoll/kqueue timer for the next deadline.
    ///
    /// It keeps polling until no future is woken, so a future that wakes itself
    /// every time it's polled makes this method loop forever.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. epoll/kqueue returned an error
    /// 2. root future completed
    /// 3. a previous call panicked, the event loop is poisoned then
    pub fn drain_events_without_blocking(&mut self) -> Result<(), EventLoopError> {
        self.drain(Some(Duration::ZERO))
    }

    /// Runs the event loop on the current thread until the root future finishes.
    ///
    /// This is the way to use the runtime as the main one, without an external event loop:
    /// it blocks in epoll/kqueue until there is something to do, then drains like
    /// [`drain_events_without_blocking`](Self::drain_events_without_blocking).
    ///
    /// Events pushed by [`Context::dispatch`](crate::Context::dispatch) have no effect
    /// once this method is called.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. epoll/kqueue returned an error
    /// 2. a previous call panicked, the event loop is poisoned then
    pub fn spin(&mut self) -> Result<(), EventLoopError> {
        loop {
            match self.drain(None) {
                Ok(()) => {}
                Err(EventLoopError::RootFinished) => return Ok(()),
                Err(err) => return Err(err),
            }
            self.ctx.storage.events.clear();
        }
    }

    fn drain(&mut self, timeout: Option<Duration>) -> Result<(), EventLoopError> {
        match self.state {
            LoopState::Running => {}
            LoopState::Finished => return Err(EventLoopError::RootFinished),
            LoopState::Poisoned => return Err(EventLoopError::Poisoned),
        }
        self.state = LoopState::Poisoned;
        let polled = self.run_until_idle(timeout);
        self.state = LoopState::Running;
        if polled?.is_pending() {
            return Ok(());
        }
        self.state = LoopState::Finished;
        self.ctx.storage.tasks.drop_all();
        self.flush()?;
        Err(EventLoopError::RootFinished)
    }

    fn run_until_idle(&self, mut timeout: Option<Duration>) -> rustix::io::Result<Poll<()>> {
        loop {
            self.process_selector_events(timeout)?;
            timeout = Some(Duration::ZERO);
            match self.ctx.storage.tasks.run_ready() {
                Ran::Idle => break,
                Ran::Progress => {}
                Ran::RootFinished => return Ok(Poll::Ready(())),
            }
        }
        self.flush()?;
        Ok(Poll::Pending)
    }

    fn process_selector_events(&self, mut timeout: Option<Duration>) -> rustix::io::Result<()> {
        let storage = self.ctx.storage;
        let mut events = [None; EVENTS_PER_CALL];
        loop {
            let full = self.ctx.selector.poll(&mut events, timeout)?;
            timeout = Some(Duration::ZERO);
            for event in events.iter().map_while(|event| *event) {
                match event {
                    SelectorEvent::Io { fd, ready } => storage.io_waiters.wake_ready(fd, ready),
                    SelectorEvent::Notify => storage.notification.fire(),
                    SelectorEvent::Timer => {
                        let now = storage.timers.now();
                        while let Some(waker) = storage.timers.take_expired(now) {
                            waker.wake();
                        }
                    }
                }
            }
            if !full {
                return Ok(());
            }
        }
    }

    fn flush(&self) -> rustix::io::Result<()> {
        let timers = &self.ctx.storage.timers;
        self.ctx
            .selector
            .flush(timers.next_deadline(), timers.now())
    }

    /// Makes the event loop's file descriptor readable and wakes up a task
    /// that waits on [`Context::notified`](crate::Context::notified)
    /// once you call [`drain_events_without_blocking`](Self::drain_events_without_blocking).
    ///
    /// This is the way to pass data from the external world into the event loop:
    /// store the data somewhere the task can reach it, then call this method.
    ///
    /// # Errors
    ///
    /// Returns an error if a syscall fails.
    pub fn notify(&self) -> rustix::io::Result<()> {
        self.ctx.selector.notify()
    }

    /// Returns an iterator that pops events pushed by [`Context::dispatch`](crate::Context::dispatch).
    ///
    /// This is the way to pass data from the event loop to the external world.
    pub fn events(&self) -> impl Iterator<Item = E> {
        self.ctx.storage.events.iter_removing()
    }
}

impl<
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> Drop for EventLoop<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn drop(&mut self) {
        self.ctx.storage.tasks.drop_all();
        self.ctx.storage.events.clear();
    }
}

impl<
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> AsFd for EventLoop<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.ctx.selector.as_fd()
    }
}

#[cfg(test)]
mod tests;

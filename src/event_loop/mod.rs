mod error;

use core::{mem, task::Poll, time::Duration};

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
    's,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
    R = (),
> {
    pub(crate) ctx: Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
    state: LoopState<R>,
}

enum LoopState<R> {
    Running,
    Finished(R),
    Done,
    Poisoned,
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
    R,
> EventLoop<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS, R>
{
    /// Creates an event loop and polls given future, along with every task it wakes, until no
    /// task is woken.
    ///
    /// If the future finishes right away, the loop is finished from the start: the first drain
    /// returns its output.
    ///
    /// The future must fit `ROOT_TASK_SIZE` bytes and be aligned to at most 16 bytes, otherwise
    /// the program doesn't compile.
    ///
    /// # Errors
    ///
    /// Returns an error if creating the epoll/kqueue instance failed, or it returned an error
    /// during initial poll.
    ///
    /// # Safety
    ///
    /// 1. Every [`Waker`](core::task::Waker) handed to the loop's futures must be dropped before
    ///    `storage` is moved or dropped.
    /// 2. The returned event loop must be dropped, not leaked (e.g. with [`core::mem::forget`]).
    pub unsafe fn new<F, Fut>(
        storage: &'s mut LoopStorage<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        f: F,
    ) -> Result<Self, EventLoopError>
    where
        F: FnOnce(Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>) -> Fut,
        Fut: Future<Output = R> + 's,
    {
        let selector = Selector::new()?;
        let ctx = storage.claim(selector);
        let mut event_loop = Self {
            ctx,
            state: LoopState::Running,
        };
        ctx.storage.tasks.spawn_root(f(ctx));
        if ctx.storage.tasks.run_ready() == Ran::RootFinished {
            event_loop.finish()?;
            return Ok(event_loop);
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
    /// Returns `Poll::Ready` with the output of the root future once it has finished. Tasks are
    /// dropped when the root finishes.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. epoll/kqueue returned an error
    /// 2. a previous call panicked, the event loop is poisoned then
    /// 3. the loop has already returned the output of the root future
    pub fn drain_events_without_blocking(&mut self) -> Result<Poll<R>, EventLoopError> {
        self.drain(Some(Duration::ZERO))
    }

    /// Runs the event loop on the current thread until the root future finishes, returns its
    /// output.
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
    /// 3. the loop has already returned the output of the root future
    pub fn spin(&mut self) -> Result<R, EventLoopError> {
        loop {
            if let Poll::Ready(output) = self.drain(None)? {
                return Ok(output);
            }
            self.ctx.storage.events.clear();
        }
    }

    fn drain(&mut self, timeout: Option<Duration>) -> Result<Poll<R>, EventLoopError> {
        match self.state {
            LoopState::Running => {}
            LoopState::Finished(_) => return Ok(Poll::Ready(self.take_output())),
            LoopState::Done => return Err(EventLoopError::AlreadyFinished),
            LoopState::Poisoned => return Err(EventLoopError::Poisoned),
        }
        self.state = LoopState::Poisoned;
        let polled = self.run_until_idle(timeout);
        self.state = LoopState::Running;
        if polled?.is_pending() {
            return Ok(Poll::Pending);
        }
        self.finish()?;
        Ok(Poll::Ready(self.take_output()))
    }

    fn finish(&mut self) -> rustix::io::Result<()> {
        // SAFETY: the root has just finished, and `new` is its only writer, with a future whose
        // output is `R`.
        let output = unsafe { self.ctx.storage.tasks.take_root_output::<R>() };
        self.state = LoopState::Finished(output);
        self.ctx.storage.tasks.drop_all();
        self.flush()
    }

    fn take_output(&mut self) -> R {
        let LoopState::Finished(output) = mem::replace(&mut self.state, LoopState::Done) else {
            unreachable!("only a finished loop has an output");
        };
        output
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
    R,
> Drop for EventLoop<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS, R>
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
    R,
> AsFd for EventLoop<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS, R>
{
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.ctx.selector.as_fd()
    }
}

#[cfg(test)]
mod tests;

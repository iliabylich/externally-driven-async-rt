use core::{future::Future, time::Duration};

use crate::{
    JoinHandle, NotEnoughResources, Notified, Reserve, Sleep, Timeout,
    data::ring_buffer::RingBuffer,
    io::IoWaiters,
    notify::Notification,
    selector::Selector,
    tasks::Tasks,
    time::{Instant, Timers},
};

/// A handle of the event loop that you are currently in.
///
/// Used to spawn tasks, sleep, dispatch events to the external world and start IO operations.
///
/// # Panics
///
/// Wakers can only be woken on the same thread that created an
/// [`EventLoop`](crate::EventLoop), otherwise waking panics.
#[must_use]
pub struct Context<'s, E: 'static, const TASK_SIZE: usize> {
    pub(crate) timers: &'s Timers<'s>,
    pub(crate) io_waiters: &'s IoWaiters<'s>,
    pub(crate) tasks: &'s Tasks<'s, TASK_SIZE>,
    pub(crate) notification: &'s Notification,
    pub(crate) events: &'s RingBuffer<'s, E>,
    pub(crate) selector: &'s Selector,
}

impl<'s, E: 'static, const TASK_SIZE: usize> Context<'s, E, TASK_SIZE> {
    /// Pushes given `event` into the queue that [`EventLoop::events`](crate::EventLoop::events)
    /// pops from.
    ///
    /// # Errors
    ///
    /// Returns `event` back if the queue already holds [`LoopStorageConfig::events`](crate::LoopStorageConfig::events)
    /// events.
    pub fn dispatch(&self, event: E) -> Result<(), E> {
        self.events.push(event)
    }

    /// Spawns a task with a given async closure.
    ///
    /// Both the future and its output must fit into `TASK_SIZE`,
    /// and both must be aligned to at most 16 bytes, otherwise the program doesn't compile.
    ///
    /// Returns a join handle, a future that resolves to the output of the task once it's
    /// finished. A finished task keeps its slot until the join handle returns its output.
    /// Dropping the handle detaches the task, which keeps running until it finishes and then
    /// drops its output.
    ///
    /// # Errors
    ///
    /// Returns an error if all [`LoopStorageConfig::tasks`](crate::LoopStorageConfig::tasks) task slots are taken, the
    /// future returned by `f` is dropped without being polled then. Use
    /// [`reserve_task`](Self::reserve_task) to wait for a free slot instead.
    pub fn spawn<F, Fut>(&self, f: F) -> Result<JoinHandle<'s, TASK_SIZE, Fut>, NotEnoughResources>
    where
        F: FnOnce(Self) -> Fut,
        Fut: Future + 's,
    {
        self.tasks.spawn(f(*self))
    }

    /// Reserves a task slot.
    ///
    /// This method returns a future that is resolved once a slot in the internal
    /// pool of tasks is available.
    ///
    /// The future stays pending until some other task finishes and frees a slot.
    ///
    /// # Errors
    ///
    /// Only one task can wait for a free slot at a time. The future resolves to
    /// [`SlotWaiterTakenError`](crate::SlotWaiterTakenError) if all
    /// [`LoopStorageConfig::tasks`](crate::LoopStorageConfig::tasks) slots are taken and another task already waits.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub const fn reserve_task(&self) -> Reserve<'s, E, TASK_SIZE> {
        Reserve::new(*self)
    }

    /// Sleeps for `duration`.
    ///
    /// # Errors
    ///
    /// The returned future resolves to an error if all [`LoopStorageConfig::timers`](crate::LoopStorageConfig::timers)
    /// timer slots are taken.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn sleep(&self, duration: Duration) -> Sleep<'s> {
        self.timers
            .sleep_until(Instant::now().saturating_add(duration))
    }

    /// Runs `future` with a timeout of `duration`, resolves to `Ok(MaybeTimedOut::Timeout)` in case of a timeout.
    ///
    /// # Errors
    ///
    /// The returned future resolves to an error if all [`LoopStorageConfig::timers`](crate::LoopStorageConfig::timers)
    /// timer slots are taken.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe if `future` is.
    pub fn timeout<F: Future>(&self, duration: Duration, future: F) -> Timeout<'s, F> {
        Timeout::new(future, self.sleep(duration))
    }

    /// Waits until [`EventLoop::notify`](crate::EventLoop::notify) is called.
    ///
    /// Notifications don't queue up: any number of `notify()` calls made before the future is
    /// polled resolve it only once.
    ///
    /// Only one task can wait for a notification at a time.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub const fn notified(&self) -> Notified<'s> {
        self.notification.notified()
    }
}

impl<E: 'static, const TASK_SIZE: usize> Clone for Context<'_, E, TASK_SIZE> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: 'static, const TASK_SIZE: usize> Copy for Context<'_, E, TASK_SIZE> {}

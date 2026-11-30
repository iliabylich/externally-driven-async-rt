use crate::{
    Context,
    tasks::{JoinHandle, PoolTask, TaskId},
};

/// A task reservation that can be used to spawn a task without waiting for a free slot.
#[must_use = "a reservation holds a task slot until it is spawned into or dropped"]
pub struct TaskReservation<
    's,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> {
    ctx: Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
    id: TaskId<'s, TASK_SIZE>,
    entry: &'s PoolTask<'s, TASK_SIZE>,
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
> TaskReservation<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    pub(super) const fn new(
        ctx: Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        id: TaskId<'s, TASK_SIZE>,
        entry: &'s PoolTask<'s, TASK_SIZE>,
    ) -> Self {
        Self { ctx, id, entry }
    }

    /// Spawns a task with a given async closure, using a reserved slot that is held by this
    /// [`TaskReservation`].
    ///
    /// The future and its output share `TASK_SIZE` bytes: the bigger of the two plus a tag must
    /// fit, and both must be aligned to at most 16 bytes, otherwise the program doesn't compile.
    ///
    /// Returns a join handle, a future that resolves to the output of the task once it's
    /// finished. A finished task keeps its slot until the join handle returns its output.
    /// Dropping the handle detaches the task, which keeps running until it finishes and then
    /// drops its output.
    pub fn spawn<F, Fut>(self, f: F) -> JoinHandle<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
    where
        F: FnOnce(Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>) -> Fut,
        Fut: Future + 's,
    {
        let future = f(self.ctx);
        let Self { ctx, id, entry } = self;
        core::mem::forget(self);
        ctx.storage.tasks.spawn_reserved(id, entry, future)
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
> Drop for TaskReservation<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn drop(&mut self) {
        self.ctx.storage.tasks.free(self.id, self.entry);
    }
}

#[cfg(test)]
mod tests {
    use core::{
        future::{Future, pending},
        pin::pin,
        task::{Context, Poll, Waker},
    };

    use crate::{
        LoopStorage, NotEnoughResources, data::wake_queue::Woken, selector::Selector,
        tasks::TaskReservation, testing::assert_yields,
    };

    type Storage<'s, const TASKS: usize> = LoopStorage<'s, u32, 1, TASKS, 64, 0, 1, 1>;

    #[test]
    fn spawning_runs_the_task_with_the_context() {
        let mut storage = Storage::<1>::new();
        let ctx = storage.claim(Selector::new().unwrap());
        let tasks = &ctx.storage.tasks;
        let (id, entry) = tasks.pool.alloc().unwrap();
        let mut handle =
            pin!(TaskReservation::new(ctx, id, entry).spawn(async |ctx| ctx.dispatch(1).unwrap()));
        let _ = tasks.run_ready();
        assert_yields!(ctx.storage.events.iter_removing(), [1]);
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(handle.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn dropping_frees_the_slot_and_wakes_the_waiter() {
        let mut storage = Storage::<2>::new();
        let ctx = storage.claim(Selector::new().unwrap());
        let tasks = &ctx.storage.tasks;
        let (waiter, _) = tasks.spawn_task(pending::<()>()).unwrap();
        let _ = tasks.run_ready();
        let (id, entry) = tasks.pool.alloc().unwrap();
        let reservation = TaskReservation::new(ctx, id, entry);
        let mut reserve = pin!(ctx.reserve_task());
        let waker = tasks.queue.waker(waiter.idx);
        let mut cx = Context::from_waker(&waker);
        assert!(reserve.as_mut().poll(&mut cx).is_pending());
        drop(reservation);
        assert_eq!(tasks.queue.pop(), Some(Woken::Task(waiter.idx)));
        assert!(reserve.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn a_reserved_slot_is_not_handed_to_spawn() {
        let mut storage = Storage::<1>::new();
        let ctx = storage.claim(Selector::new().unwrap());
        let tasks = &ctx.storage.tasks;
        let (id, entry) = tasks.pool.alloc().unwrap();
        let _reservation = TaskReservation::new(ctx, id, entry);
        assert!(matches!(
            tasks.spawn_task(async {}),
            Err(NotEnoughResources::Tasks)
        ));
    }
}

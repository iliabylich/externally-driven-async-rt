use crate::{
    claimed::Claimed,
    tasks::{PoolTask, TaskId, Tasks},
};

/// A task reservation that can be used to spawn a task without waiting for a free slot.
#[must_use = "a reservation holds a task slot until it is spawned into or dropped"]
pub struct TaskReservation<
    'sel,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
> {
    tasks: &'sel Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    claimed: Claimed<'sel>,
    id: TaskId<TASK_SIZE>,
    entry: &'sel PoolTask<TASK_SIZE>,
}

impl<'sel, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    TaskReservation<'sel, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(super) const fn new(
        tasks: &'sel Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
        claimed: Claimed<'sel>,
        id: TaskId<TASK_SIZE>,
        entry: &'sel PoolTask<TASK_SIZE>,
    ) -> Self {
        Self {
            tasks,
            claimed,
            id,
            entry,
        }
    }

    /// Spawns a task using a reserved slot that is held by this [`TaskReservation`].
    ///
    /// The future and its output share `TASK_SIZE` bytes: the bigger of the two plus a tag must
    /// fit, and both must be aligned to at most 16 bytes, otherwise the program doesn't compile.
    ///
    /// Returns a join handle, a future that resolves to the output of the task once it's
    /// finished. A finished task keeps its slot until the join handle returns its output.
    /// Dropping the handle detaches the task, which keeps running until it finishes and then
    /// drops its output.
    pub fn spawn<Fut>(
        self,
        future: Fut,
    ) -> impl Future<Output = Fut::Output> + use<'sel, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
    where
        Fut: Future + 'sel,
    {
        let Self {
            tasks,
            claimed,
            id,
            entry,
        } = self;
        core::mem::forget(self);
        tasks.spawn_reserved(claimed, id, entry, future)
    }
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> Drop
    for TaskReservation<'_, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    fn drop(&mut self) {
        self.tasks.free(self.id, self.entry);
    }
}

#[cfg(test)]
mod tests {
    use core::{
        future::{Future, pending},
        pin::pin,
        sync::atomic::{AtomicBool, Ordering::Relaxed},
        task::{Context, Poll, Waker},
    };

    use crate::{
        NotEnoughResources,
        tasks::{TaskReservation, Tasks, Woken},
        testing::TasksScope,
    };

    #[test]
    fn spawning_runs_the_task() {
        static RAN: AtomicBool = AtomicBool::new(false);
        let tasks = &Tasks::<1, 64, 0>::new();
        let (scope, _root) = TasksScope::new(tasks);
        let claimed = scope.claimed();
        let (id, entry) = tasks.pool.alloc().unwrap();
        let mut handle = pin!(
            TaskReservation::new(tasks, claimed, id, entry)
                .spawn(async { RAN.store(true, Relaxed) })
        );
        let _ = tasks.run_ready();
        assert!(RAN.load(Relaxed));
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(handle.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn dropping_frees_the_slot_and_wakes_the_waiter() {
        let tasks = &Tasks::<2, 64, 0>::new();
        let (scope, _root) = TasksScope::new(tasks);
        let claimed = scope.claimed();
        let (waiter, _) = tasks.spawn_task(claimed, pending::<()>()).unwrap();
        let _ = tasks.run_ready();
        let (id, entry) = tasks.pool.alloc().unwrap();
        let reservation = TaskReservation::new(tasks, claimed, id, entry);
        let mut reserve = pin!(tasks.reserve(claimed));
        let waker = tasks.queue.waker(waiter.idx);
        let mut cx = Context::from_waker(&waker);
        assert!(reserve.as_mut().poll(&mut cx).is_pending());
        drop(reservation);
        assert_eq!(tasks.queue.pop(), Some(Woken::Task(waiter.idx)));
        assert!(reserve.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn a_reserved_slot_is_not_handed_to_spawn() {
        let tasks = &Tasks::<1, 64, 0>::new();
        let (scope, _root) = TasksScope::new(tasks);
        let claimed = scope.claimed();
        let (id, entry) = tasks.pool.alloc().unwrap();
        let _reservation = TaskReservation::new(tasks, claimed, id, entry);
        assert!(matches!(
            tasks.spawn_task(claimed, async {}),
            Err(NotEnoughResources::Tasks)
        ));
    }
}

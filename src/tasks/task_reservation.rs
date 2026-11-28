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
    tasks: &'static Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    claimed: Claimed<'sel>,
    id: TaskId<TASK_SIZE>,
    entry: &'static PoolTask<TASK_SIZE>,
}

impl<'sel, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    TaskReservation<'sel, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(super) const fn new(
        tasks: &'static Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
        claimed: Claimed<'sel>,
        id: TaskId<TASK_SIZE>,
        entry: &'static PoolTask<TASK_SIZE>,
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
    ) -> impl Future<Output = Fut::Output> + use<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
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
        testing::claimed_forever,
    };

    #[test]
    fn spawning_runs_the_task() {
        static TASKS: Tasks<1, 64, 0> = Tasks::new();
        static RAN: AtomicBool = AtomicBool::new(false);
        let (id, entry) = TASKS.pool.alloc().unwrap();
        let mut handle = pin!(
            TaskReservation::new(&TASKS, claimed_forever(), id, entry)
                .spawn(async { RAN.store(true, Relaxed) })
        );
        let _ = TASKS.run_ready();
        assert!(RAN.load(Relaxed));
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(handle.as_mut().poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn dropping_frees_the_slot_and_wakes_the_waiter() {
        static TASKS: Tasks<2, 64, 0> = Tasks::new();
        assert!(TASKS.queue.claim().is_some());
        let (waiter, _) = TASKS
            .spawn_task(claimed_forever(), pending::<()>())
            .unwrap();
        let _ = TASKS.run_ready();
        let (id, entry) = TASKS.pool.alloc().unwrap();
        let reservation = TaskReservation::new(&TASKS, claimed_forever(), id, entry);
        let mut reserve = pin!(TASKS.reserve(claimed_forever()));
        let waker = TASKS.queue.waker(waiter.idx);
        let mut cx = Context::from_waker(&waker);
        assert!(reserve.as_mut().poll(&mut cx).is_pending());
        drop(reservation);
        assert_eq!(TASKS.queue.pop(), Some(Woken::Task(waiter.idx)));
        assert!(reserve.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn a_reserved_slot_is_not_handed_to_spawn() {
        static TASKS: Tasks<1, 64, 0> = Tasks::new();
        let (id, entry) = TASKS.pool.alloc().unwrap();
        let _reservation = TaskReservation::new(&TASKS, claimed_forever(), id, entry);
        assert!(matches!(
            TASKS.spawn_task(claimed_forever(), async {}),
            Err(NotEnoughResources::Tasks)
        ));
    }
}

use crate::{
    claimed::Claimed,
    tasks::{RootSlot, Tasks},
};

pub(crate) struct TasksScope<
    'sel,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
> {
    tasks: &'sel Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    claimed: Claimed<'sel>,
}

impl<'sel, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    TasksScope<'sel, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(crate) fn new(tasks: &'sel Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>) -> (Self, RootSlot) {
        // SAFETY: tests declare their wakers after `tasks`, so they are dropped before it.
        let root = unsafe { tasks.claim() }.unwrap();
        let scope = Self {
            tasks,
            // SAFETY: `drop` drops every task of `tasks`, and the `Drop` impl makes the borrow
            // checker require `'sel` to outlive the scope, so every task spawned with this
            // `Claimed` is dropped before `'sel` ends and before `tasks` goes away. Tests never
            // leak a scope.
            claimed: unsafe { Claimed::new() },
        };
        (scope, root)
    }

    pub(crate) const fn claimed(&self) -> Claimed<'sel> {
        self.claimed
    }
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> Drop
    for TasksScope<'_, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    fn drop(&mut self) {
        self.tasks.drop_all();
    }
}

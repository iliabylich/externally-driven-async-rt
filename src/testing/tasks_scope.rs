use crate::{
    claimed::Claimed,
    tasks::{RootSlot, Tasks},
};

pub(crate) struct TasksScope<
    's,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
> {
    tasks: &'s Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    claimed: Claimed<'s>,
}

impl<'s, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    TasksScope<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(crate) fn new(tasks: &'s Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>) -> (Self, RootSlot) {
        // SAFETY: tests declare their wakers after `tasks`, so they are dropped before it.
        let root = unsafe { tasks.claim() }.unwrap();
        let scope = Self {
            tasks,
            // SAFETY: `drop` drops every task of `tasks`, and the `Drop` impl makes the borrow
            // checker require `'s` to outlive the scope, so every task spawned with this
            // `Claimed` is dropped before `'s` ends and before `tasks` goes away. Tests never
            // leak a scope.
            claimed: unsafe { Claimed::new() },
        };
        (scope, root)
    }

    pub(crate) const fn claimed(&self) -> Claimed<'s> {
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

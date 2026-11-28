use crate::tasks::Tasks;

pub(crate) trait TasksTestingExt {
    fn claimed() -> Self;
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> TasksTestingExt
    for Tasks<'_, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    fn claimed() -> Self {
        let this = Self::new();
        assert!(this.claim());
        this
    }
}

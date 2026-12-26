use crate::{
    Context,
    tasks::{JoinHandle, PoolTask},
};

/// A task reservation that can be used to spawn a task without waiting for a free slot.
#[must_use = "a reservation holds a task slot until it is spawned into or dropped"]
pub struct TaskReservation<'s, E: 'static, const TASK_SIZE: usize> {
    ctx: Context<'s, E, TASK_SIZE>,
    idx: usize,
    version: u16,
    entry: &'s PoolTask<'s, TASK_SIZE>,
}

impl<'s, E: 'static, const TASK_SIZE: usize> TaskReservation<'s, E, TASK_SIZE> {
    pub(super) const fn new(
        ctx: Context<'s, E, TASK_SIZE>,
        idx: usize,
        version: u16,
        entry: &'s PoolTask<'s, TASK_SIZE>,
    ) -> Self {
        Self {
            ctx,
            idx,
            version,
            entry,
        }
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
    pub fn spawn<F, Fut>(self, f: F) -> JoinHandle<'s, TASK_SIZE, Fut::Output>
    where
        F: FnOnce(Context<'s, E, TASK_SIZE>) -> Fut,
        Fut: Future + 's,
    {
        let future = f(self.ctx);
        let Self {
            ctx,
            idx,
            version,
            entry,
        } = self;
        core::mem::forget(self);
        ctx.resources
            .tasks
            .spawn_reserved(idx, version, entry, future)
    }
}

impl<E: 'static, const TASK_SIZE: usize> Drop for TaskReservation<'_, E, TASK_SIZE> {
    fn drop(&mut self) {
        self.ctx
            .resources
            .tasks
            .free(self.idx, self.version, self.entry);
    }
}

mod pool_task;
mod slot_waiter_taken_error;
mod task_entry;
mod task_reservation;
mod wake_queue;

use core::{
    marker::PhantomData,
    mem::DropGuard,
    pin::Pin,
    task::{Context, Poll, ready},
};

pub(crate) use self::wake_queue::RootSlot;
use self::{
    pool_task::{PoolTask, Slot, TaskId},
    task_entry::TaskEntry,
    wake_queue::{WakeQueue, Woken},
};
pub use self::{slot_waiter_taken_error::SlotWaiterTakenError, task_reservation::TaskReservation};
use crate::{NotEnoughResources, claimed::Claimed, data::pool::ObjectPool, waker_slot::WakerSlot};

#[must_use]
pub(crate) struct Tasks<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> {
    pool: ObjectPool<PoolTask<TASK_SIZE>, TASKS>,
    queue: WakeQueue<TASKS>,
    root: TaskEntry<ROOT_TASK_SIZE>,
    slot_waiter: WakerSlot,
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(crate) const fn new() -> Self {
        Self {
            pool: ObjectPool::new([const { PoolTask::new() }; TASKS]),
            queue: WakeQueue::new(),
            root: TaskEntry::new(),
            slot_waiter: WakerSlot::new(),
        }
    }

    pub(crate) fn claim(&self) -> Option<RootSlot> {
        self.queue.claim()
    }

    pub(crate) async fn reserve<'sel>(
        &'static self,
        claimed: Claimed<'sel>,
    ) -> Result<TaskReservation<'sel, TASKS, TASK_SIZE, ROOT_TASK_SIZE>, SlotWaiterTakenError> {
        if let Some((id, entry)) = self.pool.alloc() {
            return Ok(TaskReservation::new(self, claimed, id, entry));
        }
        if self.slot_waiter.is_set() {
            return Err(SlotWaiterTakenError);
        }
        let guard = DropGuard::new(self, |tasks: &Self| {
            tasks.slot_waiter.take();
        });
        let (id, entry) = core::future::poll_fn(|cx| {
            if let Some(allocated) = self.pool.alloc() {
                return Poll::Ready(allocated);
            }
            self.slot_waiter.store(cx.waker());
            Poll::Pending
        })
        .await;
        drop(guard);
        Ok(TaskReservation::new(self, claimed, id, entry))
    }

    pub(crate) fn spawn<'sel, Fut>(
        &'static self,
        claimed: Claimed<'sel>,
        future: Fut,
    ) -> Result<JoinHandle<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>, NotEnoughResources>
    where
        Fut: Future + 'sel,
    {
        let (_, join) = self.spawn_task(claimed, future)?;
        Ok(join)
    }

    fn spawn_task<'sel, Fut>(
        &'static self,
        claimed: Claimed<'sel>,
        future: Fut,
    ) -> Result<
        (
            TaskId<TASK_SIZE>,
            JoinHandle<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>,
        ),
        NotEnoughResources,
    >
    where
        Fut: Future + 'sel,
    {
        let (id, entry) = self.pool.alloc().ok_or(NotEnoughResources::Tasks)?;
        Ok((id, self.spawn_reserved(claimed, id, entry, future)))
    }

    pub(crate) fn spawn_root<'sel, Fut>(
        &'static self,
        _: RootSlot,
        claimed: Claimed<'sel>,
        future: Fut,
    ) where
        Fut: Future<Output = ()> + 'sel,
    {
        self.root.write_future(claimed, future);
        self.queue.push_root();
    }

    fn spawn_reserved<'sel, Fut>(
        &'static self,
        claimed: Claimed<'sel>,
        id: TaskId<TASK_SIZE>,
        entry: &'static PoolTask<TASK_SIZE>,
        future: Fut,
    ) -> JoinHandle<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
    where
        Fut: Future + 'sel,
    {
        entry.write_future(claimed, future);
        self.queue.push(id.idx);
        JoinHandle {
            tasks: self,
            id,
            output: PhantomData,
        }
    }

    fn free(&self, id: TaskId<TASK_SIZE>, entry: &PoolTask<TASK_SIZE>) {
        entry.clear();
        self.pool.free(id);
        self.slot_waiter.wake_by_ref();
    }

    fn drop_join(&self, id: TaskId<TASK_SIZE>) {
        let Some(entry) = self.pool.get_versioned(id) else {
            return;
        };
        match entry.drop_join() {
            Slot::Keep => {}
            Slot::Free => self.free(id, entry),
        }
    }

    pub(crate) fn run_ready(&'static self) -> Ran {
        let mut ran = Ran::Idle;
        loop {
            match self.queue.pop() {
                None => return ran,
                Some(Woken::Root) => {
                    if self.run_root().is_ready() {
                        return Ran::RootFinished;
                    }
                }
                Some(Woken::Task(idx)) => self.run_task(idx),
            }
            ran = Ran::Progress;
        }
    }

    fn run_root(&'static self) -> Poll<()> {
        ready!(self.root.poll(&self.queue.root_waker()));
        self.root.clear();
        Poll::Ready(())
    }

    fn run_task(&'static self, idx: u32) {
        let (id, entry) = self.pool.get(idx);
        match entry.poll(&self.queue.waker(idx)) {
            Slot::Keep => {}
            Slot::Free => self.free(id, entry),
        }
    }

    pub(crate) fn drop_all(&self) {
        self.root.clear();
        while let Some((id, entry)) = self.pool.iter().find(|(_, entry)| entry.has_task()) {
            self.free(id, entry);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum Ran {
    Idle,
    Progress,
    RootFinished,
}

#[must_use]
pub(crate) struct JoinHandle<
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    Fut: Future,
> {
    tasks: &'static Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    id: TaskId<TASK_SIZE>,
    output: PhantomData<*const Fut>,
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize, Fut: Future> Future
    for JoinHandle<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
{
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Fut::Output> {
        let Some(entry) = self.tasks.pool.get_versioned(self.id) else {
            unreachable!("a task is freed before its join handle is done with it");
        };
        // SAFETY: only `spawn_reserved` builds a join handle, right after writing a `Fut` into the
        // task of `id`, and the version of `id` still matches, so the task still holds it.
        let output = ready!(unsafe { entry.poll_join::<Fut>(cx.waker()) });
        self.tasks.free(self.id, entry);
        Poll::Ready(output)
    }
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize, Fut: Future> Drop
    for JoinHandle<TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
{
    fn drop(&mut self) {
        self.tasks.drop_join(self.id);
    }
}

// SAFETY: `Tasks` never leaves the crate. In the event loop it lives in a `LoopStorage`, which is
// only used from its loop's thread, and tests only use a static `Tasks` from the single test that
// declares it. Its `WakeQueue` also asserts that every waker is woken on the owner thread.
unsafe impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> Sync
    for Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
}

#[cfg(test)]
mod tests;

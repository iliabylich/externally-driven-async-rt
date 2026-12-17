mod pool_task;
mod task_reservation;

use core::{
    cell::Cell,
    pin::Pin,
    task::{self, Poll, ready},
};

use self::pool_task::{PoolTask, Slot};
pub use self::task_reservation::TaskReservation;
use crate::{
    BlobTooSmallError, Context, NotEnoughResources,
    data::{
        blob::Blob,
        object_pool::ObjectPool,
        type_erased_inline_future::{OutputKey, TypeErasedInlineFuture},
        wake_queue::{WakeQueue, WakeTaskId},
        waker_slot::WakerSlot,
    },
    errors::SlotWaiterTakenError,
};

#[must_use]
pub(crate) struct Tasks<'s, const TASK_SIZE: usize> {
    pool: ObjectPool<'s, (PoolTask<'s, TASK_SIZE>, Cell<u16>)>,
    queue: WakeQueue<'s>,
    slot_waiter: WakerSlot,
}

impl<'s, const TASK_SIZE: usize> Tasks<'s, TASK_SIZE> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(ObjectPool::<(PoolTask<TASK_SIZE>, Cell<u16>)>::required_size(capacity))
            .saturating_add(WakeQueue::required_size(capacity))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'s>) -> Result<Self, BlobTooSmallError> {
        let pool = ObjectPool::new(capacity, blob)?;
        let queue = WakeQueue::new(capacity, blob)?;
        let tasks = Self {
            pool,
            queue,
            slot_waiter: WakerSlot::new(),
        };
        Ok(tasks)
    }

    pub(crate) fn claim(&'s self) {
        self.queue.claim();
    }

    pub(crate) fn spawn<Fut>(
        &'s self,
        future: Fut,
    ) -> Result<JoinHandle<'s, TASK_SIZE, Fut>, NotEnoughResources>
    where
        Fut: Future + 's,
    {
        let (idx, (entry, version)) = self.pool.alloc().ok_or(NotEnoughResources::Tasks)?;
        Ok(self.spawn_reserved(idx, version.get(), entry, future))
    }

    pub(crate) fn push_root(&self) {
        self.queue.push(WakeTaskId::Root);
    }

    fn spawn_reserved<Fut>(
        &'s self,
        idx: usize,
        version: u16,
        entry: &'s PoolTask<'s, TASK_SIZE>,
        future: Fut,
    ) -> JoinHandle<'s, TASK_SIZE, Fut>
    where
        Fut: Future + 's,
    {
        let output = entry.write_future(future);
        self.queue.push(WakeTaskId::Task(idx));
        JoinHandle {
            tasks: self,
            idx,
            version,
            output,
        }
    }

    fn free(&self, idx: usize, version: u16, entry: &PoolTask<'s, TASK_SIZE>) {
        entry.clear();
        let (_, version_in_pool) = &self.pool[idx];
        if version_in_pool.get() != version {
            unreachable!("version mismatch: {} vs {}", version_in_pool.get(), version);
        }
        version_in_pool.update(|version| version.wrapping_add(1));
        self.pool.free(idx);
        self.slot_waiter.wake_by_ref();
    }

    fn drop_join(&self, idx: usize, version: u16) {
        let (entry, version_in_pool) = &self.pool[idx];
        if version_in_pool.get() != version {
            return;
        }
        match entry.drop_join() {
            Slot::Keep => {}
            Slot::Free => self.free(idx, version, entry),
        }
    }

    pub(crate) fn run_ready<const ROOT_SIZE: usize>(
        &self,
        root: &TypeErasedInlineFuture<'s, ROOT_SIZE>,
    ) -> Ran {
        let mut ran = Ran::Idle;
        loop {
            match self.queue.pop() {
                None => return ran,
                Some(WakeTaskId::Root) => {
                    if self.run_root(root).is_ready() {
                        return Ran::RootFinished;
                    }
                }
                Some(WakeTaskId::Task(idx)) => self.run_task(idx),
            }
            ran = Ran::Progress;
        }
    }

    fn run_root<const ROOT_SIZE: usize>(
        &self,
        root: &TypeErasedInlineFuture<'s, ROOT_SIZE>,
    ) -> Poll<()> {
        root.poll(&mut task::Context::from_waker(
            &self.queue.waker(WakeTaskId::Root),
        ))
    }

    fn run_task(&self, idx: usize) {
        let (entry, version) = &self.pool[idx];
        match entry.poll(&self.queue.waker(WakeTaskId::Task(idx))) {
            Slot::Keep => {}
            Slot::Free => self.free(idx, version.get(), entry),
        }
    }

    pub(crate) fn drop_all(&self) {
        for idx in 0..self.pool.len() {
            let (entry, version) = &self.pool[idx];
            if entry.has_task() {
                self.free(idx, version.get(), entry);
            }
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

/// A future returned by [`Context::reserve_task`](crate::Context::reserve_task).
#[must_use = "futures do nothing unless polled"]
pub struct Reserve<'s, E: 'static, const TASK_SIZE: usize> {
    ctx: Option<Context<'s, E, TASK_SIZE>>,
    waiting: bool,
}

impl<'s, E: 'static, const TASK_SIZE: usize> Reserve<'s, E, TASK_SIZE> {
    pub(crate) const fn new(ctx: Context<'s, E, TASK_SIZE>) -> Self {
        Self {
            ctx: Some(ctx),
            waiting: false,
        }
    }
}

impl<'s, E: 'static, const TASK_SIZE: usize> Future for Reserve<'s, E, TASK_SIZE> {
    type Output = Result<TaskReservation<'s, E, TASK_SIZE>, SlotWaiterTakenError>;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(ctx) = this.ctx else {
            unreachable!("a finished reserve can't be polled again");
        };
        let tasks = ctx.tasks;
        if let Some((idx, (entry, version))) = tasks.pool.alloc() {
            if this.waiting {
                tasks.slot_waiter.drop();
            }
            this.ctx = None;
            return Poll::Ready(Ok(TaskReservation::new(ctx, idx, version.get(), entry)));
        }
        if !this.waiting && tasks.slot_waiter.is_set() {
            this.ctx = None;
            return Poll::Ready(Err(SlotWaiterTakenError));
        }
        tasks.slot_waiter.store(cx.waker());
        this.waiting = true;
        Poll::Pending
    }
}

impl<E: 'static, const TASK_SIZE: usize> Drop for Reserve<'_, E, TASK_SIZE> {
    fn drop(&mut self) {
        if let Some(ctx) = self.ctx
            && self.waiting
        {
            ctx.tasks.slot_waiter.drop();
        }
    }
}

/// A future returned by [`Context::spawn`](crate::Context::spawn) and
/// [`TaskReservation::spawn`], resolves to the output of the task.
#[must_use]
pub struct JoinHandle<'s, const TASK_SIZE: usize, Fut: Future> {
    tasks: &'s Tasks<'s, TASK_SIZE>,
    idx: usize,
    version: u16,
    output: OutputKey<'s, TASK_SIZE, Fut::Output>,
}

impl<'s, const TASK_SIZE: usize, Fut: Future> JoinHandle<'s, TASK_SIZE, Fut> {
    /// Detached task for the [`JoinHandle`](JoinHandle)
    pub fn detach(self) {
        drop(self)
    }
}

impl<const TASK_SIZE: usize, Fut: Future> Future for JoinHandle<'_, TASK_SIZE, Fut> {
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Fut::Output> {
        let (entry, version) = &self.tasks.pool[self.idx];
        if version.get() != self.version {
            unreachable!("a task is freed before its join handle is done with it");
        }
        let output = ready!(entry.poll_join(&self.output, cx.waker()));
        self.tasks.free(self.idx, self.version, entry);
        Poll::Ready(output)
    }
}

impl<const TASK_SIZE: usize, Fut: Future> Drop for JoinHandle<'_, TASK_SIZE, Fut> {
    fn drop(&mut self) {
        self.tasks.drop_join(self.idx, self.version);
    }
}

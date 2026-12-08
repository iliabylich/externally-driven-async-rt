mod pool_task;
mod task_reservation;

use core::{
    pin::Pin,
    task::{self, Poll, ready},
};

use self::pool_task::{PoolTask, Slot, TaskId};
pub use self::task_reservation::TaskReservation;
use crate::{
    Context, NotEnoughResources,
    data::{
        type_erased_inline_future::{OutputKey, TypeErasedInlineFuture},
        versioned_object_pool::VersionedObjectPool,
        wake_queue::{WakeQueue, Woken},
    },
    errors::SlotWaiterTakenError,
    waker_slot::WakerSlot,
};

#[must_use]
pub(crate) struct Tasks<'s, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
{
    pool: VersionedObjectPool<PoolTask<'s, TASK_SIZE>, TASKS>,
    queue: WakeQueue<TASKS>,
    root: TypeErasedInlineFuture<'s, ROOT_TASK_SIZE>,
    slot_waiter: WakerSlot,
}

impl<'s, const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    Tasks<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE>
{
    pub(crate) const fn new() -> Self {
        Self {
            pool: VersionedObjectPool::new([const { PoolTask::new() }; TASKS]),
            queue: WakeQueue::new(),
            root: TypeErasedInlineFuture::empty(),
            slot_waiter: WakerSlot::new(),
        }
    }

    pub(crate) fn claim(&self) {
        self.queue.claim();
    }

    pub(crate) fn spawn<Fut>(
        &'s self,
        future: Fut,
    ) -> Result<JoinHandle<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>, NotEnoughResources>
    where
        Fut: Future + 's,
    {
        let (_, join) = self.spawn_task(future)?;
        Ok(join)
    }

    fn spawn_task<Fut>(
        &'s self,
        future: Fut,
    ) -> Result<
        (
            TaskId<'s, TASK_SIZE>,
            JoinHandle<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>,
        ),
        NotEnoughResources,
    >
    where
        Fut: Future + 's,
    {
        let (id, entry) = self.pool.alloc().ok_or(NotEnoughResources::Tasks)?;
        Ok((id, self.spawn_reserved(id, entry, future)))
    }

    pub(crate) fn spawn_root<Fut>(
        &self,
        future: Fut,
    ) -> OutputKey<'_, 's, ROOT_TASK_SIZE, Fut::Output>
    where
        Fut: Future + 's,
    {
        let key = self.root.write_future(future);
        self.queue.push_root();
        key
    }

    fn spawn_reserved<Fut>(
        &'s self,
        id: TaskId<'s, TASK_SIZE>,
        entry: &'s PoolTask<'s, TASK_SIZE>,
        future: Fut,
    ) -> JoinHandle<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
    where
        Fut: Future + 's,
    {
        let output = entry.write_future(future);
        self.queue.push(id.idx());
        JoinHandle {
            tasks: self,
            id,
            output,
        }
    }

    fn free(&self, id: TaskId<'s, TASK_SIZE>, entry: &PoolTask<'s, TASK_SIZE>) {
        entry.clear();
        self.pool.free(id);
        self.slot_waiter.wake_by_ref();
    }

    fn drop_join(&self, id: TaskId<'s, TASK_SIZE>) {
        let Some(entry) = self.pool.get_versioned(id) else {
            return;
        };
        match entry.drop_join() {
            Slot::Keep => {}
            Slot::Free => self.free(id, entry),
        }
    }

    pub(crate) fn run_ready(&self) -> Ran {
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

    fn run_root(&self) -> Poll<()> {
        self.root
            .poll(&mut task::Context::from_waker(&self.queue.root_waker()))
    }

    pub(crate) fn take_root_output<T>(&self, key: &OutputKey<'_, 's, ROOT_TASK_SIZE, T>) -> T {
        self.root.take_output(key)
    }

    fn run_task(&self, idx: usize) {
        let (id, entry) = self.pool.get(idx);
        match entry.poll(&self.queue.waker(idx)) {
            Slot::Keep => {}
            Slot::Free => self.free(id, entry),
        }
    }

    pub(crate) fn drop_all(&self) {
        self.root.clear();
        for idx in 0..TASKS {
            let (id, entry) = self.pool.get(idx);
            if entry.has_task() {
                self.free(id, entry);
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
pub struct Reserve<
    's,
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> {
    ctx: Option<Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>>,
    waiting: bool,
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
> Reserve<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    pub(crate) const fn new(
        ctx: Context<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
    ) -> Self {
        Self {
            ctx: Some(ctx),
            waiting: false,
        }
    }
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
> Future for Reserve<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    type Output = Result<
        TaskReservation<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>,
        SlotWaiterTakenError,
    >;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(ctx) = this.ctx else {
            unreachable!("a finished reserve can't be polled again");
        };
        let tasks = &ctx.storage.tasks;
        if let Some((id, entry)) = tasks.pool.alloc() {
            if this.waiting {
                tasks.slot_waiter.drop();
            }
            this.ctx = None;
            return Poll::Ready(Ok(TaskReservation::new(ctx, id, entry)));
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

impl<
    E: 'static,
    const EVENTS: usize,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    const TIMERS: usize,
    const FDS: usize,
> Drop for Reserve<'_, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, TIMERS, FDS>
{
    fn drop(&mut self) {
        if let Some(ctx) = self.ctx
            && self.waiting
        {
            ctx.storage.tasks.slot_waiter.drop();
        }
    }
}

/// A future returned by [`Context::spawn`](crate::Context::spawn) and
/// [`TaskReservation::spawn`], resolves to the output of the task.
#[must_use]
pub struct JoinHandle<
    's,
    const TASKS: usize,
    const TASK_SIZE: usize,
    const ROOT_TASK_SIZE: usize,
    Fut: Future,
> {
    tasks: &'s Tasks<'s, TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    id: TaskId<'s, TASK_SIZE>,
    output: OutputKey<'s, 's, TASK_SIZE, Fut::Output>,
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize, Fut: Future> Future
    for JoinHandle<'_, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
{
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Fut::Output> {
        let Some(entry) = self.tasks.pool.get_versioned(self.id) else {
            unreachable!("a task is freed before its join handle is done with it");
        };
        let output = ready!(entry.poll_join(&self.output, cx.waker()));
        self.tasks.free(self.id, entry);
        Poll::Ready(output)
    }
}

impl<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize, Fut: Future> Drop
    for JoinHandle<'_, TASKS, TASK_SIZE, ROOT_TASK_SIZE, Fut>
{
    fn drop(&mut self) {
        self.tasks.drop_join(self.id);
    }
}

use core::mem::MaybeUninit;

use crate::{
    BlobTooSmallError,
    context::Context,
    data::{
        blob::Blob, ring_buffer::RingBuffer, type_erased_inline_future::TypeErasedInlineFuture,
    },
    io::IoWaiters,
    notify::Notification,
    selector::Selector,
    tasks::Tasks,
    time::{Instant, Timers},
};

/// The number of elements of every kind that a [`LoopStorage`] holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopStorageConfig {
    /// The capacity of the queue of events that [`Context::dispatch`](crate::Context::dispatch)
    /// pushes to.
    pub events: usize,
    /// The number of tasks that can exist at the same time, not counting the root one.
    pub tasks: usize,
    /// The number of sleeps and timeouts that can be pending at the same time.
    pub timers: usize,
    /// The number of file descriptors (e.g. sockets) that can be open at the same time.
    pub fds: usize,
}

/// The main pre-allocated storage that [`EventLoop`](crate::EventLoop) needs.
///
/// A storage can be used by only one [`EventLoop`](crate::EventLoop) ever.
#[must_use]
pub struct LoopStorage<'s, E, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize> {
    timers: Timers<'s>,
    io_waiters: IoWaiters<'s>,
    tasks: Tasks<'s, TASK_SIZE>,
    notification: Notification,
    events: RingBuffer<'s, E>,
    root: TypeErasedInlineFuture<'s, ROOT_TASK_SIZE>,
    selector: Option<Selector>,
}

impl<'s, E, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>
    LoopStorage<'s, E, TASK_SIZE, ROOT_TASK_SIZE>
{
    /// The size of a blob that [`LoopStorage::new`] always accepts for given `config`.
    #[must_use]
    pub const fn required_size(config: LoopStorageConfig) -> usize {
        Timers::required_size(config.timers)
            .saturating_add(IoWaiters::required_size(config.fds))
            .saturating_add(Tasks::<TASK_SIZE>::required_size(config.tasks))
            .saturating_add(RingBuffer::<E>::required_size(config.events))
    }

    /// Constructor of an empty storage that keeps its per-element data for given `config` in
    /// `blob`.
    ///
    /// # Errors
    ///
    /// Returns an error if `blob` is smaller than [`LoopStorage::required_size`].
    pub fn new(
        config: LoopStorageConfig,
        blob: &'s mut [MaybeUninit<u8>],
    ) -> Result<Self, BlobTooSmallError> {
        let blob = &mut Blob::new(blob);
        let timers = Timers::new(Instant::now, config.timers, blob)?;
        let io_waiters = IoWaiters::new(config.fds, blob)?;
        let tasks = Tasks::new(config.tasks, blob)?;
        let events = RingBuffer::new(config.events, blob)?;
        Ok(Self {
            timers,
            io_waiters,
            tasks,
            notification: Notification::new(),
            events,
            root: TypeErasedInlineFuture::empty(),
            selector: None,
        })
    }

    pub(crate) fn claim(
        &'s mut self,
        selector: Selector,
    ) -> (
        Context<'s, E, TASK_SIZE>,
        &'s TypeErasedInlineFuture<'s, ROOT_TASK_SIZE>,
    ) {
        self.selector = Some(selector);
        let storage: &'s Self = self;
        let Some(selector) = &storage.selector else {
            unreachable!("the selector has just been stored");
        };
        storage.tasks.claim();
        let ctx = Context {
            timers: &storage.timers,
            io_waiters: &storage.io_waiters,
            tasks: &storage.tasks,
            notification: &storage.notification,
            events: &storage.events,
            selector,
        };
        (ctx, &storage.root)
    }
}

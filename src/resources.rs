use crate::{
    BlobTooSmallError, LoopStorageConfig,
    data::{blob::Blob, ring_buffer::RingBuffer},
    io::IoWaiters,
    notify::Notification,
    tasks::Tasks,
    time::Timers,
};

#[must_use]
pub(crate) struct Resources<'s, E, const TASK_SIZE: usize> {
    pub(crate) timers: Timers<'s>,
    pub(crate) io_waiters: IoWaiters<'s>,
    pub(crate) tasks: Tasks<'s, TASK_SIZE>,
    pub(crate) notification: Notification,
    pub(crate) events: RingBuffer<'s, E>,
}

impl<'s, E, const TASK_SIZE: usize> Resources<'s, E, TASK_SIZE> {
    pub(crate) const fn required_size(config: LoopStorageConfig) -> usize {
        0usize
            .saturating_add(Timers::required_size(config.timers))
            .saturating_add(IoWaiters::required_size(config.fds))
            .saturating_add(Tasks::<TASK_SIZE>::required_size(config.tasks))
            .saturating_add(RingBuffer::<E>::required_size(config.events))
    }

    pub(crate) fn new(
        config: LoopStorageConfig,
        blob: &mut Blob<'s>,
    ) -> Result<Self, BlobTooSmallError> {
        let timers = Timers::new(config.timers, blob)?;
        let io_waiters = IoWaiters::new(config.fds, blob)?;
        let tasks = Tasks::new(config.tasks, blob)?;
        let events = RingBuffer::new(config.events, blob)?;
        Ok(Self {
            timers,
            io_waiters,
            tasks,
            notification: Notification::new(),
            events,
        })
    }
}

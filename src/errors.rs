use rustix::io::Errno;

/// An error returned if statically allocated resources are not enough.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotEnoughResources {
    /// Not enough [`LoopStorageConfig::tasks`](crate::LoopStorageConfig::tasks)
    Tasks,
    /// Not enough [`LoopStorageConfig::timers`](crate::LoopStorageConfig::timers)
    Timers,
    /// Not enough [`LoopStorageConfig::fds`](crate::LoopStorageConfig::fds)
    FDs,
}

impl core::fmt::Display for NotEnoughResources {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Tasks => f.write_str("all task slots are taken"),
            Self::Timers => f.write_str("all timer slots are taken"),
            Self::FDs => f.write_str("all fd slots are taken"),
        }
    }
}

impl core::error::Error for NotEnoughResources {}

/// An error returned if the blob given to [`LoopStorage::new`](crate::LoopStorage::new) is smaller
/// than [`LoopStorage::required_size`](crate::LoopStorage::required_size).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobTooSmallError {
    needed: usize,
    left: usize,
}

impl BlobTooSmallError {
    pub(crate) const fn new(needed: usize, left: usize) -> Self {
        Self { needed, left }
    }
}

impl core::fmt::Display for BlobTooSmallError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "the blob is too small: a region needs {} bytes, but only {} are left",
            self.needed, self.left
        )
    }
}

impl core::error::Error for BlobTooSmallError {}

/// An error returned from [`Context::reserve_task`](crate::Context::reserve_task) when all
/// [`LoopStorageConfig::tasks`](crate::LoopStorageConfig::tasks) task slots are taken and another task already waits
/// for a free one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotWaiterTakenError;

impl core::fmt::Display for SlotWaiterTakenError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("another task already waits for a free task slot")
    }
}

impl core::error::Error for SlotWaiterTakenError {}

/// An error that can be returned from an [`EventLoop`](crate::EventLoop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventLoopError {
    /// An epoll or kqueue call failed.
    Io(Errno),
    /// [`EventLoop::drain_events_without_blocking`](crate::EventLoop::drain_events_without_blocking)
    /// panicked before, the [`EventLoop`](crate::EventLoop) may be in an inconsistent state, so it
    /// refuses to run. Its tasks are dropped once it's dropped.
    Poisoned,
    /// The root future has finished, and its output has already been returned by
    /// [`EventLoop::drain_events_without_blocking`](crate::EventLoop::drain_events_without_blocking)
    /// or [`EventLoop::spin`](crate::EventLoop::spin).
    AlreadyFinished,
}

impl core::fmt::Display for EventLoopError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(errno) => write!(f, "event loop IO error: {errno}"),
            Self::Poisoned => f.write_str("the event loop panicked before and is poisoned"),
            Self::AlreadyFinished => f.write_str("the event loop has already finished"),
        }
    }
}

impl core::error::Error for EventLoopError {}

impl From<Errno> for EventLoopError {
    fn from(errno: Errno) -> Self {
        Self::Io(errno)
    }
}

/// An error returned from asynchronous socket operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetError {
    /// A syscall failed.
    Os(Errno),
    /// Statically allocated resources are not enough.
    NotEnoughResources(NotEnoughResources),
}

impl core::fmt::Display for NetError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Os(errno) => write!(f, "syscall failed: {errno}"),
            Self::NotEnoughResources(err) => write!(f, "{err}"),
        }
    }
}

impl core::error::Error for NetError {}

impl From<Errno> for NetError {
    fn from(errno: Errno) -> Self {
        Self::Os(errno)
    }
}

impl From<NotEnoughResources> for NetError {
    fn from(err: NotEnoughResources) -> Self {
        Self::NotEnoughResources(err)
    }
}

/// A read error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError<E> {
    /// Reading failed.
    Io(E),
    /// The stream was closed before all expected bytes were read.
    UnexpectedEof,
}

impl<E: core::fmt::Display> core::fmt::Display for ReadError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "read failed: {err}"),
            Self::UnexpectedEof => f.write_str("stream closed before all expected bytes were read"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for ReadError<E> {}

/// A write error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteError<E> {
    /// Writing failed.
    Io(E),
    /// The stream accepted zero bytes.
    WriteZero,
}

impl<E: core::fmt::Display> core::fmt::Display for WriteError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "write failed: {err}"),
            Self::WriteZero => f.write_str("stream accepted zero bytes"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for WriteError<E> {}

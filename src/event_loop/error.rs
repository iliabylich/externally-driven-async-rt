/// An error that can be returned from an [`EventLoop`](crate::EventLoop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventLoopError {
    /// An epoll or kqueue call failed.
    Io(rustix::io::Errno),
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

impl From<rustix::io::Errno> for EventLoopError {
    fn from(errno: rustix::io::Errno) -> Self {
        Self::Io(errno)
    }
}

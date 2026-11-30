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

#[cfg(test)]
mod tests {
    use super::EventLoopError;

    #[test]
    fn errors_display_their_cause() {
        struct StartsWith<'a>(&'a str);

        impl core::fmt::Write for StartsWith<'_> {
            fn write_str(&mut self, s: &str) -> core::fmt::Result {
                match self.0.strip_prefix(s) {
                    Some(rest) => self.0 = rest,
                    None if self.0.is_empty() => {}
                    None => return Err(core::fmt::Error),
                }
                Ok(())
            }
        }

        for (error, expected) in [
            (
                EventLoopError::Io(rustix::io::Errno::BADF),
                "event loop IO error: ",
            ),
            (
                EventLoopError::Poisoned,
                "the event loop panicked before and is poisoned",
            ),
            (
                EventLoopError::AlreadyFinished,
                "the event loop has already finished",
            ),
        ] {
            let mut prefix = StartsWith(expected);
            core::fmt::write(&mut prefix, format_args!("{error}")).unwrap();
            assert_eq!(prefix.0, "", "{error:?}");
        }
    }
}

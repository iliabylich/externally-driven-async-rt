mod direction;
#[cfg(any(target_os = "linux", target_os = "android"))]
mod epoll;
mod kernel_timer;
#[cfg(target_os = "macos")]
mod kqueue;
mod selector_event;
mod timer_change;

#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "android")))]
compile_error!("externally-driven-async-rt supports only macOS, Linux and Android");

use core::time::Duration;

use rustix::fd::{AsFd, BorrowedFd};

#[cfg(any(target_os = "linux", target_os = "android"))]
use self::epoll::EpollSelector as Backend;
#[cfg(target_os = "macos")]
use self::kqueue::KqueueSelector as Backend;
pub(crate) use self::{
    direction::{Direction, Directions},
    kernel_timer::KernelTimer,
    selector_event::{EVENTS_PER_CALL, SelectorEvent},
    timer_change::TimerChange,
};
use crate::time::Instant;

#[must_use]
pub(crate) struct Selector {
    backend: Backend,
}

impl Selector {
    pub(crate) fn new() -> rustix::io::Result<Self> {
        Ok(Self {
            backend: Backend::new()?,
        })
    }

    pub(crate) fn register(&self, fd: BorrowedFd<'_>, idx: usize) -> rustix::io::Result<()> {
        self.backend.register(fd, idx)
    }

    pub(crate) fn deregister(&self, fd: BorrowedFd<'_>) -> rustix::io::Result<()> {
        self.backend.deregister(fd)
    }

    pub(crate) fn notify(&self) -> rustix::io::Result<()> {
        self.backend.notify()
    }

    pub(crate) fn flush(&self, deadline: Option<Instant>, now: Instant) -> rustix::io::Result<()> {
        self.backend.flush(deadline, now)
    }

    pub(crate) fn poll(
        &self,
        out: &mut [Option<SelectorEvent>; EVENTS_PER_CALL],
        timeout: Option<Duration>,
    ) -> rustix::io::Result<bool> {
        self.backend.poll(out, timeout)
    }

    pub(crate) fn as_fd(&self) -> BorrowedFd<'_> {
        self.backend.as_fd()
    }
}

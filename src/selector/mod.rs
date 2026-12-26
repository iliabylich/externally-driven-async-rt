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

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) use self::epoll::EpollSelector as Selector;
#[cfg(target_os = "macos")]
pub(crate) use self::kqueue::KqueueSelector as Selector;
pub(crate) use self::{
    direction::{Direction, Directions},
    kernel_timer::KernelTimer,
    selector_event::{EVENTS_PER_CALL, SelectorEvent},
    timer_change::TimerChange,
};

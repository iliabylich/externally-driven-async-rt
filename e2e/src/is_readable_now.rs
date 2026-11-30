use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fd::AsFd,
};

/// # Panics
///
/// Panics if `poll` fails.
#[must_use]
pub fn is_readable_now(fd: impl AsFd) -> bool {
    let mut fds = [PollFd::new(&fd, PollFlags::IN)];
    let ready = poll(&mut fds, Some(&Timespec::default()));
    assert!(ready.is_ok(), "poll failed: {ready:?}");
    ready == Ok(1)
}

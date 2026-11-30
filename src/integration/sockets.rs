use rustix::fd::OwnedFd;

use crate::testing::plain_socketpair;

pub(super) fn socketpair() -> (OwnedFd, OwnedFd) {
    let (a, b) = plain_socketpair();
    rustix::io::ioctl_fionbio(&a, true).unwrap();
    rustix::io::ioctl_fionbio(&b, true).unwrap();
    (a, b)
}

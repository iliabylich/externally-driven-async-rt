use rustix::fd::AsFd;

use crate::testing::FdTestingExt;

pub(super) trait FdExt: AsFd {
    fn is_readable_now(&self) -> bool {
        self.wait_readable_blocking(0)
    }
}

impl<T: AsFd + ?Sized> FdExt for T {}

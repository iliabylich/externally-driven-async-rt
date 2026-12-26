use rustix::fd::BorrowedFd;

use super::IoWaiter;

use crate::{
    BlobTooSmallError, NotEnoughResources,
    data::{blob::Blob, object_pool::ObjectPool},
    net::NetError,
    selector::{Directions, Selector},
};

#[must_use]
pub(crate) struct IoWaiters<'s> {
    pool: ObjectPool<'s, IoWaiter>,
}

impl<'s> IoWaiters<'s> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        ObjectPool::<IoWaiter>::required_size(capacity)
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'s>) -> Result<Self, BlobTooSmallError> {
        let pool = ObjectPool::new(capacity, blob)?;
        Ok(Self { pool })
    }

    pub(crate) fn register(
        &self,
        selector: &Selector,
        fd: BorrowedFd<'_>,
    ) -> Result<usize, NetError> {
        let (idx, io) = self.pool.alloc().ok_or(NotEnoughResources::FDs)?;
        if let Err(errno) = selector.register(fd, idx) {
            self.pool.free(idx);
            return Err(errno.into());
        }
        io.reset();
        Ok(idx)
    }

    pub(crate) fn deregister(&self, selector: &Selector, fd: BorrowedFd<'_>, idx: usize) {
        if let Err(errno) = selector.deregister(fd) {
            unreachable!("deregistering {fd:?} failed: {errno}");
        }
        self.pool.free(idx);
    }

    pub(crate) fn get(&self, idx: usize) -> &IoWaiter {
        &self.pool[idx]
    }

    pub(crate) fn wake_ready(&self, idx: usize, ready: Directions) {
        self.pool[idx].wake(ready);
    }
}

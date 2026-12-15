use core::{cell::RefCell, mem};

use super::blob::Blob;
use crate::BlobTooSmallError;

#[must_use]
pub(super) struct Queue<'b>(RefCell<Inner<'b>>);

impl<'b> Queue<'b> {
    pub(super) const fn required_size(capacity: usize) -> usize {
        Inner::required_size(capacity)
    }

    pub(super) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        Ok(Self(RefCell::new(Inner::new(capacity, blob)?)))
    }

    pub(super) fn push(&self, idx: usize) {
        self.0.borrow_mut().push(idx);
    }

    pub(super) fn pop(&self) -> Option<usize> {
        self.0.borrow_mut().pop()
    }
}

#[must_use]
struct Inner<'b> {
    head: Option<usize>,
    tail: Option<usize>,
    links: &'b mut [LinkState],
}

#[derive(Clone, Copy, Default)]
enum LinkState {
    #[default]
    Idle,
    Queued(Option<usize>),
}

impl<'b> Inner<'b> {
    const fn required_size(capacity: usize) -> usize {
        Blob::required_size::<LinkState>(capacity)
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let links = blob.alloc::<LinkState>(capacity)?;
        Ok(Inner {
            head: None,
            tail: None,
            links,
        })
    }

    const fn push(&mut self, idx: usize) {
        let link = &mut self.links[idx];
        if matches!(link, LinkState::Queued(_)) {
            return;
        }
        *link = LinkState::Queued(None);
        match self.tail {
            Some(tail) => self.links[tail] = LinkState::Queued(Some(idx)),
            None => self.head = Some(idx),
        }
        self.tail = Some(idx);
    }

    fn pop(&mut self) -> Option<usize> {
        let idx = self.head?;
        let LinkState::Queued(next) = mem::replace(&mut self.links[idx], LinkState::Idle) else {
            unreachable!("the head slot {idx} is not queued");
        };
        self.head = next;
        if next.is_none() {
            self.tail = None;
        }
        Some(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::Queue;
    use crate::data::blob::Blob;
    use core::mem::MaybeUninit;

    const SIZE: usize = Queue::required_size(4);

    #[test]
    fn test_full() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let queue = Queue::new(4, &mut Blob::new(&mut bytes)).unwrap();
        assert_eq!(queue.pop(), None);

        queue.push(2);
        queue.push(0);
        queue.push(3);
        queue.push(2);
        queue.push(3);
        assert_eq!(queue.pop(), Some(2));

        queue.push(2);
        assert_eq!(queue.pop(), Some(0));
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), None);

        queue.push(1);
        assert_eq!(queue.pop(), Some(1));
        assert_eq!(queue.pop(), None);
    }
}

use core::{cell::RefCell, mem};

use super::blob::Blob;
use crate::BlobTooSmallError;

#[must_use]
pub(super) struct Queue<'b>(RefCell<Inner<'b>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(super) enum Popped {
    Slot(usize),
    Extra,
}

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

    pub(super) fn push_extra(&self) {
        self.0.borrow_mut().push_extra();
    }

    pub(super) fn pop(&self) -> Option<Popped> {
        self.0.borrow_mut().pop()
    }
}

#[must_use]
struct Inner<'b> {
    head: Option<usize>,
    tail: Option<usize>,
    links: &'b mut [LinkState],
    extra: LinkState,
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
            extra: LinkState::Idle,
        })
    }

    const fn extra_idx(&self) -> usize {
        self.links.len()
    }

    const fn link(&mut self, idx: usize) -> &mut LinkState {
        if idx == self.extra_idx() {
            return &mut self.extra;
        }
        &mut self.links[idx]
    }

    fn push(&mut self, idx: usize) {
        if idx >= self.links.len() {
            unreachable!("slot {idx} is out of bounds");
        }
        self.enqueue(idx);
    }

    const fn push_extra(&mut self) {
        self.enqueue(self.extra_idx());
    }

    const fn enqueue(&mut self, idx: usize) {
        let link = self.link(idx);
        if matches!(link, LinkState::Queued(_)) {
            return;
        }
        *link = LinkState::Queued(None);
        match self.tail {
            Some(tail) => *self.link(tail) = LinkState::Queued(Some(idx)),
            None => self.head = Some(idx),
        }
        self.tail = Some(idx);
    }

    fn pop(&mut self) -> Option<Popped> {
        let idx = self.head?;
        let LinkState::Queued(next) = mem::replace(self.link(idx), LinkState::Idle) else {
            unreachable!("the head slot {idx} is not queued");
        };
        self.head = next;
        if next.is_none() {
            self.tail = None;
        }
        if idx == self.extra_idx() {
            return Some(Popped::Extra);
        }
        Some(Popped::Slot(idx))
    }
}

#[cfg(test)]
mod tests {
    use super::{Popped, Queue};
    use crate::data::blob::Blob;
    use core::mem::MaybeUninit;

    const SIZE: usize = Queue::required_size(3);

    #[test]
    fn test_full() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let queue = Queue::new(3, &mut Blob::new(&mut bytes)).unwrap();
        assert_eq!(queue.pop(), None);

        queue.push(2);
        queue.push(0);
        queue.push_extra();
        queue.push(2);
        queue.push_extra();
        assert_eq!(queue.pop(), Some(Popped::Slot(2)));

        queue.push(2);
        assert_eq!(queue.pop(), Some(Popped::Slot(0)));
        assert_eq!(queue.pop(), Some(Popped::Extra));
        assert_eq!(queue.pop(), Some(Popped::Slot(2)));
        assert_eq!(queue.pop(), None);

        queue.push(1);
        assert_eq!(queue.pop(), Some(Popped::Slot(1)));
        assert_eq!(queue.pop(), None);
    }
}

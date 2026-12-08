use core::{cell::RefCell, mem};

#[must_use]
pub(super) struct Queue<const N: usize>(RefCell<Inner<N>>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(super) enum Popped {
    Slot(usize),
    Extra,
}

impl<const N: usize> Queue<N> {
    pub(super) const fn new() -> Self {
        Self(RefCell::new(Inner::new()))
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
struct Inner<const N: usize> {
    head: Option<usize>,
    tail: Option<usize>,
    links: [LinkState; N],
    extra: LinkState,
}

#[derive(Clone, Copy)]
enum LinkState {
    Idle,
    Queued(Option<usize>),
}

impl<const N: usize> Inner<N> {
    const EXTRA: usize = N;

    const fn new() -> Self {
        Self {
            head: None,
            tail: None,
            links: [LinkState::Idle; N],
            extra: LinkState::Idle,
        }
    }

    const fn link(&mut self, idx: usize) -> &mut LinkState {
        if idx == Self::EXTRA {
            return &mut self.extra;
        }
        &mut self.links[idx]
    }

    fn push(&mut self, idx: usize) {
        if idx >= N {
            unreachable!("slot {idx} is out of bounds");
        }
        self.enqueue(idx);
    }

    const fn push_extra(&mut self) {
        self.enqueue(Self::EXTRA);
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
        if idx == Self::EXTRA {
            return Some(Popped::Extra);
        }
        Some(Popped::Slot(idx))
    }
}

#[cfg(test)]
mod tests {
    use super::{Popped, Queue};

    #[test]
    fn test_full() {
        let queue = Queue::<3>::new();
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

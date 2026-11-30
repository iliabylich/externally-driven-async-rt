use core::cell::Cell;

#[must_use]
pub(crate) struct RingBuffer<T, const N: usize> {
    slots: [Cell<Option<T>>; N],
    head: Cell<usize>,
    tail: Cell<usize>,
}

impl<T, const N: usize> RingBuffer<T, N> {
    pub(crate) const fn new() -> Self {
        const {
            assert!(N > 0, "ring buffer capacity must not be zero");
        }
        Self {
            slots: [const { Cell::new(None) }; N],
            head: Cell::new(0),
            tail: Cell::new(0),
        }
    }

    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        let tail = self.tail.get();
        let slot = self.slot(tail);
        let previous = slot.take();
        if previous.is_some() {
            slot.set(previous);
            return Err(value);
        }
        slot.set(Some(value));
        self.tail.set(Self::next(tail));
        Ok(())
    }

    fn pop(&self) -> Option<T> {
        let head = self.head.get();
        let value = self.slot(head).take();
        if value.is_some() {
            self.head.set(Self::next(head));
        }
        value
    }

    pub(crate) fn clear(&self) {
        while self.pop().is_some() {}
    }

    fn slot(&self, index: usize) -> &Cell<Option<T>> {
        let Some(slot) = self.slots.get(index) else {
            unreachable!("ring buffer indices stay below the capacity");
        };
        slot
    }

    const fn next(index: usize) -> usize {
        let next = index.wrapping_add(1);
        if next == N { 0 } else { next }
    }

    pub(crate) fn iter_removing(&self) -> impl Iterator<Item = T> {
        core::iter::from_fn(|| self.pop())
    }
}

#[cfg(test)]
mod tests {
    use super::RingBuffer;

    #[test]
    fn test_full() {
        let buffer = RingBuffer::<u32, 3>::new();
        assert_eq!(buffer.pop(), None);

        assert_eq!(buffer.push(1), Ok(()));
        assert_eq!(buffer.push(2), Ok(()));
        assert_eq!(buffer.push(3), Ok(()));
        assert_eq!(buffer.push(4), Err(4));

        assert_eq!(buffer.pop(), Some(1));
        assert_eq!(buffer.push(4), Ok(()));

        let mut removed = buffer.iter_removing();
        assert_eq!(removed.next(), Some(2));
        assert_eq!(removed.next(), Some(3));
        assert_eq!(removed.next(), Some(4));
        assert_eq!(removed.next(), None);

        assert_eq!(buffer.push(5), Ok(()));
        assert_eq!(buffer.push(6), Ok(()));
        buffer.clear();
        assert_eq!(buffer.pop(), None);
    }
}

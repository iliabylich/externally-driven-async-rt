use core::cell::UnsafeCell;

#[must_use]
pub(crate) struct RingBuffer<T, const N: usize>(UnsafeCell<Inner<T, N>>);

impl<T, const N: usize> RingBuffer<T, N> {
    pub(crate) const fn new() -> Self {
        Self(UnsafeCell::new(Inner::new()))
    }

    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.0) }).push(value)
    }

    pub(crate) fn pop(&self) -> Option<T> {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.0) }).pop()
    }

    pub(crate) fn clear(&self) {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.0) }).clear();
    }
}

#[must_use]
struct Inner<T, const N: usize> {
    slots: [Option<T>; N],
    head: usize,
    tail: usize,
}

impl<T, const N: usize> Inner<T, N> {
    const fn new() -> Self {
        const {
            assert!(N > 0, "ring buffer capacity must not be zero");
        }
        Self {
            slots: [const { None }; N],
            head: 0,
            tail: 0,
        }
    }

    fn push(&mut self, value: T) -> Result<(), T> {
        let slot = &mut self.slots[self.tail];
        if slot.is_some() {
            return Err(value);
        }
        *slot = Some(value);
        self.tail = Self::next(self.tail);
        Ok(())
    }

    fn pop(&mut self) -> Option<T> {
        let value = self.slots[self.head].take()?;
        self.head = Self::next(self.head);
        Some(value)
    }

    fn clear(&mut self) {
        while self.pop().is_some() {}
    }

    const fn next(index: usize) -> usize {
        let next = index.wrapping_add(1);
        if next == N { 0 } else { next }
    }
}

#[cfg(test)]
mod tests {
    use super::RingBuffer;

    #[test]
    fn test_full() {
        let buffer = RingBuffer::<u8, 3>::new();
        assert_eq!(buffer.pop(), None);

        assert_eq!(buffer.push(1), Ok(()));
        assert_eq!(buffer.push(2), Ok(()));
        assert_eq!(buffer.push(3), Ok(()));
        assert_eq!(buffer.push(4), Err(4));

        assert_eq!(buffer.pop(), Some(1));
        assert_eq!(buffer.push(4), Ok(()));

        let mut iter = core::iter::from_fn(|| buffer.pop());
        assert_eq!(iter.next(), Some(2));
        assert_eq!(iter.next(), Some(3));
        assert_eq!(iter.next(), Some(4));
        assert_eq!(iter.next(), None);

        assert_eq!(buffer.push(5), Ok(()));
        assert_eq!(buffer.push(6), Ok(()));
        buffer.clear();
        assert_eq!(buffer.pop(), None);
    }
}

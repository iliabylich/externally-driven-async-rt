use core::cell::RefCell;

use super::blob::Blob;
use crate::BlobTooSmallError;

#[must_use]
pub(crate) struct RingBuffer<'b, T>(RefCell<Inner<'b, T>>);

impl<'b, T> RingBuffer<'b, T> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        Inner::<T>::required_size(capacity)
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        Ok(Self(RefCell::new(Inner::new(capacity, blob)?)))
    }

    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        self.0.borrow_mut().push(value)
    }

    pub(crate) fn pop(&self) -> Option<T> {
        self.0.borrow_mut().pop()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    pub(crate) fn clear(&self) {
        self.0.borrow_mut().clear();
    }
}

#[must_use]
struct Inner<'b, T> {
    slots: &'b mut [Option<T>],
    head: usize,
    tail: usize,
}

impl<'b, T> Inner<'b, T> {
    const fn required_size(capacity: usize) -> usize {
        Blob::required_size::<Option<T>>(capacity)
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let slots = blob.alloc::<Option<T>>(capacity)?;
        Ok(Inner {
            slots,
            head: 0,
            tail: 0,
        })
    }

    fn push(&mut self, value: T) -> Result<(), T> {
        let Some(slot @ None) = self.slots.get_mut(self.tail) else {
            return Err(value);
        };
        *slot = Some(value);
        self.tail = self.next(self.tail);
        Ok(())
    }

    fn pop(&mut self) -> Option<T> {
        let value = self.slots.get_mut(self.head)?.take()?;
        self.head = self.next(self.head);
        Some(value)
    }

    fn is_empty(&self) -> bool {
        self.slots.get(self.head).is_none_or(Option::is_none)
    }

    fn clear(&mut self) {
        while self.pop().is_some() {}
    }

    const fn next(&self, index: usize) -> usize {
        let next = index.wrapping_add(1);
        if next == self.slots.len() { 0 } else { next }
    }
}

#[cfg(test)]
mod tests {
    use super::RingBuffer;
    use crate::data::blob::Blob;
    use core::mem::MaybeUninit;

    const SIZE: usize = RingBuffer::<u8>::required_size(3);

    #[test]
    fn empty_buffer_is_always_full() {
        let mut bytes = [MaybeUninit::uninit(); RingBuffer::<u8>::required_size(0)];
        let buffer = RingBuffer::<u8>::new(0, &mut Blob::new(&mut bytes)).unwrap();
        assert!(buffer.is_empty());
        assert_eq!(buffer.push(1), Err(1));
        assert_eq!(buffer.pop(), None);
    }

    #[test]
    fn test_full() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let buffer = RingBuffer::<u8>::new(3, &mut Blob::new(&mut bytes)).unwrap();
        assert_eq!(buffer.pop(), None);
        assert!(buffer.is_empty());

        assert_eq!(buffer.push(1), Ok(()));
        assert!(!buffer.is_empty());
        assert_eq!(buffer.push(2), Ok(()));
        assert_eq!(buffer.push(3), Ok(()));
        assert_eq!(buffer.push(4), Err(4));
        assert!(!buffer.is_empty());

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
        assert!(buffer.is_empty());
        assert_eq!(buffer.pop(), None);
    }
}

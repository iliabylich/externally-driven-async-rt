use core::cell::RefCell;

use super::blob::Blob;
use crate::BlobTooSmallError;

#[must_use]
pub(crate) struct IndexedMinHeap<'b, V>(RefCell<Inner<'b, V>>);

impl<'b, V: Ord + Copy> IndexedMinHeap<'b, V> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        Inner::<V>::required_size(capacity)
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        Ok(Self(RefCell::new(Inner::new(capacity, blob)?)))
    }

    pub(crate) fn insert(&self, idx: usize, value: V) {
        self.0.borrow_mut().insert(idx, value);
    }

    pub(crate) fn remove(&self, idx: usize) {
        self.0.borrow_mut().remove(idx);
    }

    pub(crate) fn try_remove(&self, idx: usize) {
        self.0.borrow_mut().try_remove(idx);
    }

    pub(crate) fn peek(&self) -> Option<(usize, V)> {
        self.0.borrow().peek()
    }
}

#[must_use]
struct Inner<'b, V> {
    len: usize,
    heap: &'b mut [Option<(usize, V)>],
    external_idx_to_heap_idx: &'b mut [Option<usize>],
}

impl<'b, V: Ord + Copy> Inner<'b, V> {
    const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(Blob::required_size::<Option<(usize, V)>>(capacity))
            .saturating_add(Blob::required_size::<Option<usize>>(capacity))
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let heap = blob.alloc::<Option<(usize, V)>>(capacity)?;
        let external_idx_to_heap_idx = blob.alloc::<Option<usize>>(capacity)?;
        Ok(Self {
            len: 0,
            heap,
            external_idx_to_heap_idx,
        })
    }

    fn entry_at(&self, heap_idx: usize) -> (usize, V) {
        let Some(entry) = self.heap[heap_idx] else {
            unreachable!("heap index {heap_idx} has no value");
        };
        entry
    }

    fn value_at(&self, heap_idx: usize) -> V {
        self.entry_at(heap_idx).1
    }

    fn swap(&mut self, a: usize, b: usize) {
        self.heap.swap(a, b);
        self.external_idx_to_heap_idx[self.entry_at(a).0] = Some(a);
        self.external_idx_to_heap_idx[self.entry_at(b).0] = Some(b);
    }

    fn sift_up(&mut self, mut heap_idx: usize) {
        while heap_idx > 0 {
            let parent = heap_idx.wrapping_sub(1) / 2;
            if self.value_at(heap_idx) >= self.value_at(parent) {
                return;
            }
            self.swap(heap_idx, parent);
            heap_idx = parent;
        }
    }

    fn sift_down(&mut self, mut heap_idx: usize) {
        loop {
            let left = heap_idx.wrapping_mul(2).wrapping_add(1);
            let right = left.wrapping_add(1);
            let mut smallest = heap_idx;
            for child in [left, right] {
                if child < self.len && self.value_at(child) < self.value_at(smallest) {
                    smallest = child;
                }
            }
            if smallest == heap_idx {
                return;
            }
            self.swap(heap_idx, smallest);
            heap_idx = smallest;
        }
    }

    const fn contains(&self, external_idx: usize) -> bool {
        self.external_idx_to_heap_idx[external_idx].is_some()
    }

    fn insert(&mut self, external_idx: usize, value: V) {
        let heap_idx = self.len;
        if self.external_idx_to_heap_idx[external_idx]
            .replace(heap_idx)
            .is_some()
        {
            unreachable!("{external_idx} is already in the heap");
        }
        self.heap[heap_idx] = Some((external_idx, value));
        self.len = heap_idx.wrapping_add(1);
        self.sift_up(heap_idx);
    }

    fn remove(&mut self, external_idx: usize) {
        let Some(heap_idx) = self.external_idx_to_heap_idx[external_idx] else {
            unreachable!("{external_idx} is not in the heap");
        };
        let last = self.len.wrapping_sub(1);
        self.swap(heap_idx, last);
        self.heap[last] = None;
        self.external_idx_to_heap_idx[external_idx] = None;
        self.len = last;
        if heap_idx < last {
            self.sift_down(heap_idx);
            self.sift_up(heap_idx);
        }
    }

    fn try_remove(&mut self, external_idx: usize) {
        if self.contains(external_idx) {
            self.remove(external_idx);
        }
    }

    const fn peek(&self) -> Option<(usize, V)> {
        self.heap.first().copied().flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::IndexedMinHeap;
    use crate::data::blob::Blob;
    use core::mem::MaybeUninit;

    const SIZE: usize = IndexedMinHeap::<u8>::required_size(7);

    #[test]
    fn full_test() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let heap = IndexedMinHeap::<u8>::new(7, &mut Blob::new(&mut bytes)).unwrap();
        assert_eq!(heap.peek(), None);
        heap.try_remove(0);
        assert_eq!(heap.peek(), None);

        heap.insert(0, 70);
        assert_eq!(heap.peek(), Some((0, 70)));
        heap.insert(1, 60);
        assert_eq!(heap.peek(), Some((1, 60)));
        heap.insert(2, 50);
        assert_eq!(heap.peek(), Some((2, 50)));
        heap.insert(3, 40);
        assert_eq!(heap.peek(), Some((3, 40)));
        heap.insert(4, 30);
        assert_eq!(heap.peek(), Some((4, 30)));
        heap.insert(5, 20);
        assert_eq!(heap.peek(), Some((5, 20)));
        heap.insert(6, 10);
        assert_eq!(heap.peek(), Some((6, 10)));

        heap.remove(3);
        assert_eq!(heap.peek(), Some((6, 10)));
        heap.try_remove(3);
        assert_eq!(heap.peek(), Some((6, 10)));

        heap.insert(3, 5);
        assert_eq!(heap.peek(), Some((3, 5)));

        heap.try_remove(3);
        assert_eq!(heap.peek(), Some((6, 10)));
        heap.remove(6);
        assert_eq!(heap.peek(), Some((5, 20)));
        heap.remove(5);
        assert_eq!(heap.peek(), Some((4, 30)));
        heap.remove(4);
        assert_eq!(heap.peek(), Some((2, 50)));
        heap.remove(2);
        assert_eq!(heap.peek(), Some((1, 60)));
        heap.remove(1);
        assert_eq!(heap.peek(), Some((0, 70)));
        heap.remove(0);
        assert_eq!(heap.peek(), None);
    }
}

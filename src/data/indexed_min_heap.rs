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

    pub(crate) fn contains(&self, idx: usize) -> bool {
        self.0.borrow().contains(idx)
    }

    pub(crate) fn insert(&self, idx: usize, value: V) {
        self.0.borrow_mut().insert(idx, value);
    }

    pub(crate) fn remove(&self, idx: usize) {
        self.0.borrow_mut().remove(idx);
    }

    pub(crate) fn peek(&self) -> Option<(usize, V)> {
        self.0.borrow().peek()
    }
}

#[must_use]
struct Inner<'b, V> {
    len: usize,
    values: &'b mut [Option<V>],
    heap_idx_to_external_idx: &'b mut [usize],
    external_idx_to_heap_idx: &'b mut [Option<usize>],
}

impl<'b, V: Ord + Copy> Inner<'b, V> {
    const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(Blob::required_size::<Option<V>>(capacity))
            .saturating_add(Blob::required_size::<usize>(capacity))
            .saturating_add(Blob::required_size::<Option<usize>>(capacity))
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let values = blob.alloc::<Option<V>>(capacity)?;
        let heap_idx_to_external_idx = blob.alloc::<usize>(capacity)?;
        let external_idx_to_heap_idx = blob.alloc::<Option<usize>>(capacity)?;
        Ok(Self {
            len: 0,
            values,
            heap_idx_to_external_idx,
            external_idx_to_heap_idx,
        })
    }

    fn value_at(&self, heap_idx: usize) -> V {
        let Some(value) = self.values[heap_idx] else {
            unreachable!("heap index {heap_idx} has no value");
        };
        value
    }

    const fn swap(&mut self, a: usize, b: usize) {
        self.values.swap(a, b);
        self.heap_idx_to_external_idx.swap(a, b);
        self.external_idx_to_heap_idx[self.heap_idx_to_external_idx[a]] = Some(a);
        self.external_idx_to_heap_idx[self.heap_idx_to_external_idx[b]] = Some(b);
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
        self.values[heap_idx] = Some(value);
        self.heap_idx_to_external_idx[heap_idx] = external_idx;
        self.len = heap_idx.wrapping_add(1);
        self.sift_up(heap_idx);
    }

    fn remove(&mut self, external_idx: usize) {
        let Some(heap_idx) = self.external_idx_to_heap_idx[external_idx].take() else {
            unreachable!("{external_idx} is not in the heap");
        };
        let last = self.len.wrapping_sub(1);
        let moved_value = self.values[last].take();
        self.len = last;
        if heap_idx == last {
            return;
        }
        let moved_external_idx = self.heap_idx_to_external_idx[last];
        self.values[heap_idx] = moved_value;
        self.heap_idx_to_external_idx[heap_idx] = moved_external_idx;
        self.external_idx_to_heap_idx[moved_external_idx] = Some(heap_idx);
        self.sift_down(heap_idx);
        self.sift_up(heap_idx);
    }

    fn peek(&self) -> Option<(usize, V)> {
        if self.len == 0 {
            return None;
        }
        Some((self.heap_idx_to_external_idx[0], self.value_at(0)))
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
        assert!(!heap.contains(0));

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
        assert!(!heap.contains(3));
        assert_eq!(heap.peek(), Some((6, 10)));

        heap.insert(3, 5);
        assert!(heap.contains(3));
        assert_eq!(heap.peek(), Some((3, 5)));

        heap.remove(3);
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

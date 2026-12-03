use core::cell::UnsafeCell;

#[must_use]
pub(crate) struct IndexedMinHeap<V, const N: usize>(UnsafeCell<Inner<V, N>>);

impl<V: Ord + Copy, const N: usize> IndexedMinHeap<V, N> {
    pub(crate) const fn new() -> Self {
        Self(UnsafeCell::new(Inner::new()))
    }

    pub(crate) const fn contains(&self, idx: usize) -> bool {
        // SAFETY: !Sync, and the `&` doesn't outlive this call.
        (unsafe { &*UnsafeCell::raw_get(&raw const self.0) }).contains(idx)
    }

    pub(crate) fn insert(&self, idx: usize, value: V) {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.0) }).insert(idx, value);
    }

    pub(crate) fn remove(&self, idx: usize) {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.0) }).remove(idx);
    }

    pub(crate) fn peek(&self) -> Option<(usize, V)> {
        // SAFETY: !Sync, and the `&` doesn't outlive this call.
        (unsafe { &*UnsafeCell::raw_get(&raw const self.0) }).peek()
    }
}

#[must_use]
struct Inner<V, const N: usize> {
    len: usize,
    values: [Option<V>; N],
    heap_idx_to_external_idx: [usize; N],
    external_idx_to_heap_idx: [Option<usize>; N],
}

impl<V: Ord + Copy, const N: usize> Inner<V, N> {
    const fn new() -> Self {
        Self {
            len: 0,
            values: [None; N],
            heap_idx_to_external_idx: [0; N],
            external_idx_to_heap_idx: [None; N],
        }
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

    #[test]
    fn full_test() {
        let heap = IndexedMinHeap::<u8, 7>::new();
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

use core::cell::Cell;

use crate::data::u32_to_usize;

#[must_use]
pub(crate) struct IndexedMinHeap<K, const N: usize> {
    len: Cell<usize>,
    heap: [Cell<u32>; N],
    keys: [Cell<Option<K>>; N],
    positions: [Cell<usize>; N],
}

impl<K: Ord + Copy, const N: usize> IndexedMinHeap<K, N> {
    pub(crate) const fn new() -> Self {
        Self {
            len: Cell::new(0),
            heap: [const { Cell::new(0) }; N],
            keys: [const { Cell::new(None) }; N],
            positions: [const { Cell::new(0) }; N],
        }
    }

    const fn idx_at(&self, pos: usize) -> u32 {
        self.heap[pos].get()
    }

    fn key_at(&self, pos: usize) -> K {
        let idx = self.idx_at(pos);
        let Some(key) = self.keys[u32_to_usize(idx)].get() else {
            unreachable!("slot {idx} at heap position {pos} has no key");
        };
        key
    }

    fn place(&self, pos: usize, idx: u32) {
        self.heap[pos].set(idx);
        self.positions[u32_to_usize(idx)].set(pos);
    }

    fn swap(&self, a: usize, b: usize) {
        let idx_a = self.idx_at(a);
        let idx_b = self.idx_at(b);
        self.place(a, idx_b);
        self.place(b, idx_a);
    }

    fn sift_up(&self, mut pos: usize) {
        while pos > 0 {
            let parent = pos.wrapping_sub(1) / 2;
            if self.key_at(pos) >= self.key_at(parent) {
                return;
            }
            self.swap(pos, parent);
            pos = parent;
        }
    }

    fn sift_down(&self, mut pos: usize) {
        let len = self.len.get();
        loop {
            let left = pos.wrapping_mul(2).wrapping_add(1);
            let right = left.wrapping_add(1);
            let mut smallest = pos;
            if left < len && self.key_at(left) < self.key_at(smallest) {
                smallest = left;
            }
            if right < len && self.key_at(right) < self.key_at(smallest) {
                smallest = right;
            }
            if smallest == pos {
                return;
            }
            self.swap(pos, smallest);
            pos = smallest;
        }
    }

    pub(crate) const fn contains(&self, idx: u32) -> bool {
        self.keys[u32_to_usize(idx)].get().is_some()
    }

    pub(crate) fn insert(&self, idx: u32, key: K) {
        if self.keys[u32_to_usize(idx)].replace(Some(key)).is_some() {
            unreachable!("slot {idx} is already in the heap");
        }
        let pos = self.len.get();
        self.place(pos, idx);
        self.len.set(pos.wrapping_add(1));
        self.sift_up(pos);
    }

    pub(crate) fn remove(&self, idx: u32) {
        if self.keys[u32_to_usize(idx)].get().is_none() {
            unreachable!("slot {idx} is not in the heap");
        }
        let pos = self.positions[u32_to_usize(idx)].get();
        let last = self.len.get().wrapping_sub(1);
        self.swap(pos, last);
        self.len.set(last);
        self.keys[u32_to_usize(idx)].set(None);
        if pos < last {
            self.sift_down(pos);
            self.sift_up(pos);
        }
    }

    pub(crate) fn peek(&self) -> Option<(u32, K)> {
        if self.len.get() == 0 {
            return None;
        }
        Some((self.idx_at(0), self.key_at(0)))
    }
}

#[cfg(test)]
mod tests {
    use super::IndexedMinHeap;

    #[test]
    fn full_test() {
        let heap = IndexedMinHeap::<u32, 7>::new();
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

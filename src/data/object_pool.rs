use core::cell::RefCell;

use super::blob::Blob;
use crate::BlobTooSmallError;

#[must_use]
pub(crate) struct ObjectPool<'b, T> {
    indexes: RefCell<Indexes<'b>>,
    values: &'b mut [T],
}

impl<'b, T> ObjectPool<'b, T> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(Indexes::required_size(capacity))
            .saturating_add(Blob::required_size::<T>(capacity))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError>
    where
        T: Default,
    {
        let indexes = Indexes::new(capacity, blob)?;
        let values = blob.alloc::<T>(capacity)?;
        let pool = Self {
            indexes: RefCell::new(indexes),
            values,
        };
        Ok(pool)
    }

    pub(crate) const fn len(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn alloc(&self) -> Option<(usize, &T)> {
        let idx = self.indexes.borrow_mut().alloc()?;
        Some((idx, &self.values[idx]))
    }

    pub(crate) fn free(&self, idx: usize) {
        self.indexes.borrow_mut().free(idx);
    }
}

impl<T> core::ops::Index<usize> for ObjectPool<'_, T> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        &self.values[index]
    }
}

#[must_use]
struct Indexes<'b> {
    free_head: Option<usize>,
    slots: &'b mut [Slot],
}

#[must_use]
enum Slot {
    Free { next: Option<usize> },
    Used,
}

impl Default for Slot {
    fn default() -> Self {
        Self::Free { next: None }
    }
}

impl<'b> Indexes<'b> {
    const fn required_size(capacity: usize) -> usize {
        Blob::required_size::<Slot>(capacity)
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let slots = blob.alloc::<Slot>(capacity)?;
        for next in 1..capacity {
            slots[next.wrapping_sub(1)] = Slot::Free { next: Some(next) };
        }
        let free_head = if capacity == 0 { None } else { Some(0) };
        let indexes = Self { free_head, slots };
        Ok(indexes)
    }

    fn alloc(&mut self) -> Option<usize> {
        let idx = self.free_head?;
        let Slot::Free { next } = self.slots[idx] else {
            unreachable!("the free list points at an used slot");
        };
        self.slots[idx] = Slot::Used;
        self.free_head = next;
        Some(idx)
    }

    fn free(&mut self, idx: usize) {
        let Slot::Used = self.slots[idx] else {
            unreachable!("slot {idx} is freed while vacant");
        };
        self.slots[idx] = Slot::Free {
            next: self.free_head,
        };
        self.free_head = Some(idx);
    }
}

#[cfg(test)]
mod tests {
    use super::ObjectPool;
    use crate::data::blob::Blob;
    use core::{cell::Cell, mem::MaybeUninit};

    type Pool<'b> = ObjectPool<'b, Cell<u8>>;
    const SIZE: usize = Pool::required_size(3);

    #[test]
    fn empty_pool_has_nothing_to_alloc() {
        let mut bytes = [MaybeUninit::uninit(); Pool::required_size(0)];
        let pool = Pool::new(0, &mut Blob::new(&mut bytes)).unwrap();
        assert!(pool.alloc().is_none());
    }

    #[test]
    fn full_test() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let pool = Pool::new(3, &mut Blob::new(&mut bytes)).unwrap();
        let pool = &pool;
        let alloc = |value| {
            let (idx, slot) = pool.alloc()?;
            slot.set(value);
            Some(idx)
        };
        let value = |idx| pool[idx].get();

        let a = alloc(1).unwrap();
        let b = alloc(2).unwrap();
        let c = alloc(3).unwrap();
        assert!(pool.alloc().is_none());
        assert_eq!([a, b, c].map(value), [1, 2, 3]);

        pool.free(b);
        let b2 = alloc(4).unwrap();
        assert!(pool.alloc().is_none());
        assert_eq!([a, b2, c].map(value), [1, 4, 3]);

        pool.free(a);
        pool.free(b2);
        pool.free(c);
        assert!([5, 6, 7].map(alloc).iter().all(Option::is_some));
        assert!(pool.alloc().is_none());
    }
}

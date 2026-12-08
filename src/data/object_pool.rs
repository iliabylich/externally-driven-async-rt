use core::cell::UnsafeCell;

#[must_use]
pub(crate) struct ObjectPool<T, const N: usize> {
    inner: UnsafeCell<Inner<N>>,
    values: [T; N],
}

impl<T, const N: usize> ObjectPool<T, N> {
    pub(crate) const fn new(values: [T; N]) -> Self {
        Self {
            inner: UnsafeCell::new(Inner::new()),
            values,
        }
    }

    pub(crate) fn alloc(&self) -> Option<(usize, &T)> {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this statement.
        let idx = (unsafe { &mut *UnsafeCell::raw_get(&raw const self.inner) }).alloc()?;
        Some((idx, &self.values[idx]))
    }

    pub(crate) fn free(&self, idx: usize) {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.inner) }).free(idx);
    }
}

impl<T, const N: usize> core::ops::Index<usize> for ObjectPool<T, N> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        &self.values[index]
    }
}

#[must_use]
struct Inner<const N: usize> {
    free_head: Option<usize>,
    slots: [Slot; N],
}

#[must_use]
enum Slot {
    Free { next: Option<usize> },
    Used,
}

impl<const N: usize> Inner<N> {
    const fn new() -> Self {
        Self {
            free_head: Some(0),
            slots: const {
                assert!(N > 0, "object pool capacity must not be zero");
                let mut slots = [const { Slot::Free { next: None } }; N];
                let mut idx: usize = 1;
                while idx < N {
                    slots[idx.wrapping_sub(1)] = Slot::Free { next: Some(idx) };
                    idx = idx.wrapping_add(1);
                }
                slots
            },
        }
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
    use core::cell::Cell;

    #[test]
    fn full_test() {
        let pool = &ObjectPool::<Cell<u8>, 3>::new([const { Cell::new(0) }; 3]);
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

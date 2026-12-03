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

    pub(crate) const fn get(&self, idx: usize) -> &T {
        &self.values[idx]
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &T)> {
        // SAFETY: !Sync, and the `&` doesn't outlive this statement.
        let mut cursor = (unsafe { &*UnsafeCell::raw_get(&raw const self.inner) }).used_head;
        core::iter::from_fn(move || {
            let idx = cursor?;
            // SAFETY: !Sync, and the `&` doesn't outlive this statement.
            let Slot::Used { next, .. } =
                (unsafe { &*UnsafeCell::raw_get(&raw const self.inner) }).slots[idx]
            else {
                unreachable!("the used list points at a vacant slot");
            };
            cursor = next;
            Some((idx, &self.values[idx]))
        })
    }
}

#[must_use]
struct Inner<const N: usize> {
    free_head: Option<usize>,
    used_head: Option<usize>,
    slots: [Slot; N],
}

#[must_use]
enum Slot {
    Free {
        next: Option<usize>,
    },
    Used {
        prev: Option<usize>,
        next: Option<usize>,
    },
}

impl<const N: usize> Inner<N> {
    const fn new() -> Self {
        Self {
            free_head: Some(0),
            used_head: None,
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
        self.slots[idx] = Slot::Used {
            prev: None,
            next: self.used_head,
        };
        if let Some(head) = self.used_head {
            let Slot::Used { prev, .. } = &mut self.slots[head] else {
                unreachable!("the used list points at a vacant slot");
            };
            *prev = Some(idx);
        }
        self.free_head = next;
        self.used_head = Some(idx);
        Some(idx)
    }

    fn free(&mut self, idx: usize) {
        let Slot::Used { prev, next } = self.slots[idx] else {
            unreachable!("slot {idx} is freed while vacant");
        };
        self.slots[idx] = Slot::Free {
            next: self.free_head,
        };
        match prev {
            Some(prev) => {
                let Slot::Used {
                    next: prev_next, ..
                } = &mut self.slots[prev]
                else {
                    unreachable!("the used list points at a vacant slot");
                };
                *prev_next = next;
            }
            None => self.used_head = next,
        }
        if let Some(next) = next {
            let Slot::Used {
                prev: next_prev, ..
            } = &mut self.slots[next]
            else {
                unreachable!("the used list points at a vacant slot");
            };
            *next_prev = prev;
        }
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
        let value = |idx| pool.get(idx).get();

        let a = alloc(1).unwrap();
        let b = alloc(2).unwrap();
        let c = alloc(3).unwrap();
        assert!(pool.alloc().is_none());
        assert_eq!([a, b, c].map(value), [1, 2, 3]);

        pool.free(b);
        let b2 = alloc(4).unwrap();
        assert!(pool.alloc().is_none());
        assert_eq!([a, b2, c].map(value), [1, 4, 3]);

        let mut freed = pool.iter().map(|(idx, slot)| {
            pool.free(idx);
            (idx, slot.get())
        });
        assert_eq!(freed.next(), Some((b2, 4)));
        assert_eq!(freed.next(), Some((c, 3)));
        assert_eq!(freed.next(), Some((a, 1)));
        assert_eq!(freed.next(), None);

        assert!(pool.iter().next().is_none());
    }
}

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

    pub(crate) fn alloc(&self) -> Option<(VersionedIndex<T>, &T)> {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this statement.
        let (idx, version) =
            (unsafe { &mut *UnsafeCell::raw_get(&raw const self.inner) }).alloc()?;
        Some((VersionedIndex::new(idx, version), &self.values[idx]))
    }

    pub(crate) fn free(&self, index: VersionedIndex<T>) {
        // SAFETY: !Sync, and the `&mut` doesn't outlive this call.
        (unsafe { &mut *UnsafeCell::raw_get(&raw const self.inner) })
            .free(index.idx(), index.version);
    }

    pub(crate) fn get(&self, idx: usize) -> (VersionedIndex<T>, &T) {
        // SAFETY: !Sync, and the `&` doesn't outlive this statement.
        let (Slot::Free { version, .. } | Slot::Used { version, .. }) =
            (unsafe { &*UnsafeCell::raw_get(&raw const self.inner) }).slots[idx];
        (VersionedIndex::new(idx, version), &self.values[idx])
    }

    pub(crate) fn get_versioned(&self, index: VersionedIndex<T>) -> Option<&T> {
        let (current, value) = self.get(index.idx());
        if current != index {
            return None;
        }
        Some(value)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (VersionedIndex<T>, &T)> {
        // SAFETY: !Sync, and the `&` doesn't outlive this statement.
        let mut cursor = (unsafe { &*UnsafeCell::raw_get(&raw const self.inner) }).used_head;
        core::iter::from_fn(move || {
            let idx = cursor?;
            // SAFETY: !Sync, and the `&` doesn't outlive this statement.
            let Slot::Used { version, next, .. } =
                (unsafe { &*UnsafeCell::raw_get(&raw const self.inner) }).slots[idx]
            else {
                unreachable!("the used list points at a vacant slot");
            };
            cursor = next;
            Some((VersionedIndex::new(idx, version), &self.values[idx]))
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
        version: u16,
        next: Option<usize>,
    },
    Used {
        version: u16,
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
                assert!(N <= 0xFFFF_FFFF, "object pool capacity must fit in u32");
                let mut slots = [const {
                    Slot::Free {
                        version: 0,
                        next: None,
                    }
                }; N];
                let mut idx: usize = 1;
                while idx < N {
                    slots[idx.wrapping_sub(1)] = Slot::Free {
                        version: 0,
                        next: Some(idx),
                    };
                    idx = idx.wrapping_add(1);
                }
                slots
            },
        }
    }

    fn alloc(&mut self) -> Option<(usize, u16)> {
        let idx = self.free_head?;
        let Slot::Free { version, next } = self.slots[idx] else {
            unreachable!("the free list points at an used slot");
        };
        let version = version.wrapping_add(1);
        self.slots[idx] = Slot::Used {
            version,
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
        Some((idx, version))
    }

    fn free(&mut self, idx: usize, version: u16) {
        let Slot::Used {
            version: current,
            prev,
            next,
        } = self.slots[idx]
        else {
            unreachable!("the used list points at a vacant slot");
        };
        if current != version {
            unreachable!("version mismatch: {current} vs {version}");
        }
        self.slots[idx] = Slot::Free {
            version: current.wrapping_add(1),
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

#[must_use]
pub(crate) struct VersionedIndex<T> {
    idx: u32,
    pub(crate) version: u16,
    _marker: core::marker::PhantomData<fn() -> T>,
}

impl<T> VersionedIndex<T> {
    fn new(idx: usize, version: u16) -> Self {
        let Ok(idx) = u32::try_from(idx) else {
            unreachable!("pool index {idx} doesn't fit into u32");
        };
        Self {
            idx,
            version,
            _marker: core::marker::PhantomData,
        }
    }

    pub(crate) fn idx(self) -> usize {
        let Ok(idx) = usize::try_from(self.idx) else {
            unreachable!("pool index {} doesn't fit into usize", self.idx);
        };
        idx
    }
}

impl<T> Clone for VersionedIndex<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for VersionedIndex<T> {}

impl<T> PartialEq for VersionedIndex<T> {
    fn eq(&self, other: &Self) -> bool {
        self.idx == other.idx && self.version == other.version
    }
}

impl<T> Eq for VersionedIndex<T> {}

impl<T> core::fmt::Debug for VersionedIndex<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "VersionedIndex({}v{})", self.idx, self.version)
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
            let (index, slot) = pool.alloc()?;
            slot.set(value);
            Some(index)
        };
        let value = |index| pool.get_versioned(index).map(Cell::get);

        let a = alloc(1).unwrap();
        let b = alloc(2).unwrap();
        let c = alloc(3).unwrap();
        assert!(pool.alloc().is_none());

        let (current, b_value) = pool.get(b.idx());
        assert_eq!((current, b_value.get()), (b, 2));

        assert_eq!([a, b, c].map(value), [Some(1), Some(2), Some(3)]);

        pool.free(b);
        assert_eq!([a, b, c].map(value), [Some(1), None, Some(3)]);

        let b2 = alloc(4).unwrap();
        assert_eq!([a, b, c, b2].map(value), [Some(1), None, Some(3), Some(4)]);

        let mut freed = pool.iter().map(|(index, slot)| {
            pool.free(index);
            (index, slot.get())
        });
        assert_eq!(freed.next(), Some((b2, 4)));
        assert_eq!(freed.next(), Some((c, 3)));
        assert_eq!(freed.next(), Some((a, 1)));
        assert_eq!(freed.next(), None);

        assert!(pool.iter().next().is_none());
        assert_eq!([a, c, b2].map(value), [None; 3]);
    }
}

use core::{cell::Cell, marker::PhantomData};

use super::object_pool::ObjectPool;

#[must_use]
pub(crate) struct VersionedObjectPool<T, const N: usize> {
    pool: ObjectPool<T, N>,
    versions: [Cell<u16>; N],
}

impl<T, const N: usize> VersionedObjectPool<T, N> {
    pub(crate) const fn new(values: [T; N]) -> Self {
        const {
            assert!(N <= 0xFFFF_FFFF, "object pool capacity must fit in u32");
        }
        Self {
            pool: ObjectPool::new(values),
            versions: [const { Cell::new(0) }; N],
        }
    }

    fn index(&self, idx: usize) -> VersionedIndex<T> {
        VersionedIndex::new(idx, self.versions[idx].get())
    }

    pub(crate) fn alloc(&self) -> Option<(VersionedIndex<T>, &T)> {
        let (idx, value) = self.pool.alloc()?;
        Some((self.index(idx), value))
    }

    pub(crate) fn free(&self, index: VersionedIndex<T>) {
        let version = &self.versions[index.idx()];
        if version.get() != index.version {
            unreachable!("version mismatch: {} vs {}", version.get(), index.version);
        }
        version.set(version.get().wrapping_add(1));
        self.pool.free(index.idx());
    }

    pub(crate) fn get(&self, idx: usize) -> (VersionedIndex<T>, &T) {
        (self.index(idx), self.pool.get(idx))
    }

    pub(crate) fn get_versioned(&self, index: VersionedIndex<T>) -> Option<&T> {
        let (current, value) = self.get(index.idx());
        if current != index {
            return None;
        }
        Some(value)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (VersionedIndex<T>, &T)> {
        self.pool
            .iter()
            .map(|(idx, value)| (self.index(idx), value))
    }
}

#[must_use]
pub(crate) struct VersionedIndex<T> {
    idx: u32,
    version: u16,
    _marker: PhantomData<fn() -> T>,
}

impl<T> VersionedIndex<T> {
    fn new(idx: usize, version: u16) -> Self {
        let Ok(idx) = u32::try_from(idx) else {
            unreachable!("pool index {idx} doesn't fit into u32");
        };
        Self {
            idx,
            version,
            _marker: PhantomData,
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
    use super::VersionedObjectPool;
    use core::cell::Cell;

    #[test]
    fn full_test() {
        let pool = &VersionedObjectPool::<Cell<u8>, 1>::new([const { Cell::new(0) }; 1]);
        let alloc = |value| {
            let (index, slot) = pool.alloc()?;
            slot.set(value);
            Some(index)
        };
        let value = |index| pool.get_versioned(index).map(Cell::get);
        let first_in_iter = || pool.iter().next().map(|(index, _)| index);

        let old = alloc(1).unwrap();
        assert_eq!(value(old), Some(1));
        assert_eq!(pool.get(old.idx()).0, old);
        assert_eq!(first_in_iter(), Some(old));

        pool.free(old);
        assert_eq!(value(old), None);

        let new = alloc(2).unwrap();
        assert_eq!(value(old), None);
        assert_eq!(value(new), Some(2));

        pool.free(first_in_iter().unwrap());
        assert_eq!(value(new), None);
        assert_eq!(first_in_iter(), None);
    }
}

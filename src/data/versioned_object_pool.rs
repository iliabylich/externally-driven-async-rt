use core::{cell::Cell, marker::PhantomData};

use super::{blob::Blob, object_pool::ObjectPool};
use crate::BlobTooSmallError;

#[must_use]
pub(crate) struct VersionedObjectPool<'b, T> {
    pool: ObjectPool<'b, T>,
    versions: &'b [Cell<u16>],
}

impl<'b, T> VersionedObjectPool<'b, T> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        0usize
            .saturating_add(ObjectPool::<T>::required_size(capacity))
            .saturating_add(Blob::required_size::<Cell<u16>>(capacity))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError>
    where
        T: Default,
    {
        let pool = ObjectPool::new(capacity, blob)?;
        let versions = blob.alloc::<Cell<u16>>(capacity)?;
        Ok(Self { pool, versions })
    }

    pub(crate) const fn len(&self) -> usize {
        self.pool.len()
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
        version.update(|version| version.wrapping_add(1));
        self.pool.free(index.idx());
    }

    pub(crate) fn get(&self, idx: usize) -> (VersionedIndex<T>, &T) {
        (self.index(idx), &self.pool[idx])
    }

    pub(crate) fn get_versioned(&self, index: VersionedIndex<T>) -> Option<&T> {
        let (current, value) = self.get(index.idx());
        if current != index {
            return None;
        }
        Some(value)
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
    use crate::data::blob::Blob;
    use core::{cell::Cell, mem::MaybeUninit};

    type Pool<'b> = VersionedObjectPool<'b, Cell<u8>>;
    const SIZE: usize = Pool::required_size(1);

    #[test]
    fn full_test() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let pool = Pool::new(1, &mut Blob::new(&mut bytes)).unwrap();
        let pool = &pool;
        let alloc = |value| {
            let (index, slot) = pool.alloc()?;
            slot.set(value);
            Some(index)
        };
        let value = |index| pool.get_versioned(index).map(Cell::get);

        let old = alloc(1).unwrap();
        assert_eq!(value(old), Some(1));
        assert_eq!(pool.get(old.idx()).0, old);

        pool.free(old);
        assert_eq!(value(old), None);

        let new = alloc(2).unwrap();
        assert_eq!(value(old), None);
        assert_eq!(value(new), Some(2));

        pool.free(pool.get(new.idx()).0);
        assert_eq!(value(new), None);
    }
}

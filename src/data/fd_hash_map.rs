use rustix::fd::RawFd;

use super::{
    fd_tree::FdTree,
    pool::{ObjectPool, VersionedIndex},
};

#[must_use]
pub(crate) struct FdHashMap<V, const N: usize> {
    tree: FdTree<N>,
    pool: ObjectPool<V, N>,
}

impl<V, const N: usize> FdHashMap<V, N> {
    pub(crate) const fn new(values: [V; N]) -> Self {
        Self {
            tree: FdTree::new(),
            pool: ObjectPool::new(values),
        }
    }

    pub(crate) fn get(&self, key: RawFd) -> Option<&V> {
        let idx = self.tree.find(key)?;
        let (_, value) = self.pool.get(idx);
        Some(value)
    }

    pub(crate) fn insert(&self, key: RawFd) -> Option<&V> {
        let (VersionedIndex { idx, .. }, value) = self.pool.alloc()?;
        self.tree.insert(key, idx);
        Some(value)
    }

    pub(crate) fn remove(&self, key: RawFd) {
        let idx = self.tree.remove(key);
        let (index, _) = self.pool.get(idx);
        self.pool.free(index);
    }
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;

    use super::FdHashMap;

    fn get<const N: usize>(map: &FdHashMap<Cell<i32>, N>, key: i32) -> Option<i32> {
        map.get(key).map(Cell::get)
    }

    #[test]
    fn full_test() {
        let map = &FdHashMap::<Cell<i32>, 2>::new([const { Cell::new(0) }; 2]);
        assert_eq!(get(map, 1), None);

        map.insert(1).unwrap().set(10);
        assert_eq!(get(map, 1), Some(10));
        assert_eq!(get(map, 2), None);

        map.insert(2).unwrap().set(20);
        assert_eq!(get(map, 1), Some(10));
        assert_eq!(get(map, 2), Some(20));

        assert!(map.insert(3).is_none());
        assert_eq!(get(map, 1), Some(10));
        assert_eq!(get(map, 2), Some(20));

        map.remove(1);
        assert_eq!(get(map, 1), None);
        assert_eq!(get(map, 2), Some(20));

        map.insert(3).unwrap().set(30);
        assert_eq!(get(map, 3), Some(30));
        assert_eq!(get(map, 2), Some(20));

        map.remove(2);
        map.remove(3);
        assert_eq!(get(map, 1), None);
        assert_eq!(get(map, 2), None);
        assert_eq!(get(map, 3), None);
    }
}

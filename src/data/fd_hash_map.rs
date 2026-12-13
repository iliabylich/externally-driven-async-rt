use core::cell::RefCell;

use rustix::fd::RawFd;

use super::{blob::Blob, object_pool::ObjectPool};
use crate::BlobTooSmallError;

#[must_use]
pub(crate) struct FdHashMap<'b, V> {
    tree: RefCell<FdTree<'b>>,
    pool: ObjectPool<'b, V>,
}

impl<'b, V> FdHashMap<'b, V> {
    pub(crate) const fn required_size(capacity: usize) -> usize {
        FdTree::required_size(capacity).saturating_add(ObjectPool::<V>::required_size(capacity))
    }

    pub(crate) fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError>
    where
        V: Default,
    {
        let tree = FdTree::new(capacity, blob)?;
        let pool = ObjectPool::new(capacity, blob)?;
        let map = Self {
            tree: RefCell::new(tree),
            pool,
        };
        Ok(map)
    }

    pub(crate) fn get(&self, key: RawFd) -> Option<&V> {
        let idx = self.tree.borrow().find(key)?;
        Some(&self.pool[idx])
    }

    pub(crate) fn insert(&self, key: RawFd) -> Option<&V> {
        let (idx, value) = self.pool.alloc()?;
        self.tree.borrow_mut().insert(key, idx);
        Some(value)
    }

    pub(crate) fn remove(&self, key: RawFd) {
        let idx = self.tree.borrow_mut().remove(key);
        self.pool.free(idx);
    }
}

#[must_use]
struct FdTree<'b> {
    root: Option<usize>,
    nodes: &'b mut [Node],
}

#[derive(Default)]
#[must_use]
struct Node {
    key: Option<RawFd>,
    children: [Option<usize>; 4],
}

#[derive(Clone, Copy)]
enum Link {
    Root,
    Child { idx: usize, pos: usize },
}

impl Node {
    fn first_assigned_child(&self) -> Option<(usize, usize)> {
        self.children
            .iter()
            .enumerate()
            .find_map(|(pos, child)| Some((pos, (*child)?)))
    }
}

impl<'b> FdTree<'b> {
    const fn required_size(capacity: usize) -> usize {
        Blob::required_size::<Node>(capacity)
    }

    fn new(capacity: usize, blob: &mut Blob<'b>) -> Result<Self, BlobTooSmallError> {
        let nodes = blob.alloc::<Node>(capacity)?;
        Ok(Self { root: None, nodes })
    }

    fn insert(&mut self, key: RawFd, idx: usize) {
        let link = self.link(key);
        if self.get_link(link).is_some() {
            unreachable!("key {key} is already in the tree");
        }
        if self.nodes[idx].key.replace(key).is_some() {
            unreachable!("{idx} is free but still has a key");
        }
        self.set_link(link, Some(idx));
    }

    fn find(&self, key: RawFd) -> Option<usize> {
        self.get_link(self.link(key))
    }

    fn remove(&mut self, key: RawFd) -> usize {
        let link = self.link(key);
        let Some(idx) = self.get_link(link) else {
            unreachable!("removing a key that is not in the tree")
        };
        self.nodes[idx].key = None;
        let Some((mut pos, mut leaf)) = self.nodes[idx].first_assigned_child() else {
            self.set_link(link, None);
            return idx;
        };
        let mut parent = idx;
        while let Some((next_pos, next)) = self.nodes[leaf].first_assigned_child() {
            parent = leaf;
            pos = next_pos;
            leaf = next;
        }
        self.nodes[parent].children[pos] = None;
        self.nodes[leaf].children = core::mem::take(&mut self.nodes[idx].children);
        self.set_link(link, Some(leaf));
        idx
    }

    fn link(&self, key_to_find: RawFd) -> Link {
        let mut hash = hash(key_to_find);
        let mut link = Link::Root;
        while let Some(idx) = self.get_link(link) {
            let Some(key) = self.nodes[idx].key else {
                unreachable!("a linked node has no key")
            };
            if key == key_to_find {
                break;
            }
            let pos = match hash >> 62 {
                0 => 0,
                1 => 1,
                2 => 2,
                _ => 3,
            };
            link = Link::Child { idx, pos };
            hash <<= 2;
        }
        link
    }

    const fn get_link(&self, link: Link) -> Option<usize> {
        match link {
            Link::Root => self.root,
            Link::Child { idx, pos } => self.nodes[idx].children[pos],
        }
    }

    const fn set_link(&mut self, link: Link, value: Option<usize>) {
        match link {
            Link::Root => self.root = value,
            Link::Child { idx, pos } => self.nodes[idx].children[pos] = value,
        }
    }
}

fn hash(key: RawFd) -> u64 {
    const MULTIPLIER: u64 = 0x517c_c1b7_2722_0a95;
    let mut hash: u64 = 0;
    for byte in key.to_ne_bytes() {
        hash = (hash.rotate_left(5) ^ u64::from(byte)).wrapping_mul(MULTIPLIER);
    }
    hash
}

#[cfg(test)]
mod tests {
    use core::{cell::Cell, mem::MaybeUninit};

    use super::FdHashMap;
    use crate::data::blob::Blob;

    fn get(map: &FdHashMap<'_, Cell<i32>>, key: i32) -> Option<i32> {
        map.get(key).map(Cell::get)
    }

    type Map<'b> = FdHashMap<'b, Cell<i32>>;
    const SIZE: usize = Map::required_size(5);

    #[test]
    fn full_test() {
        let mut bytes = [MaybeUninit::uninit(); SIZE];
        let map = Map::new(5, &mut Blob::new(&mut bytes)).unwrap();
        let map = &map;
        let keys = [3, 4, 5, 6, 7, 8];
        assert_eq!(keys.map(|key| get(map, key)), [None; 6]);

        map.insert(3).unwrap().set(30);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), None, None, None, None, None]
        );
        map.insert(4).unwrap().set(40);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), Some(40), None, None, None, None]
        );
        map.insert(5).unwrap().set(50);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), Some(40), Some(50), None, None, None]
        );
        map.insert(6).unwrap().set(60);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), Some(40), Some(50), Some(60), None, None]
        );
        map.insert(7).unwrap().set(70);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), Some(40), Some(50), Some(60), Some(70), None]
        );

        assert!(map.insert(8).is_none());
        assert_eq!(
            keys.map(|key| get(map, key)),
            [Some(30), Some(40), Some(50), Some(60), Some(70), None]
        );

        map.remove(3);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, Some(40), Some(50), Some(60), Some(70), None]
        );

        map.insert(8).unwrap().set(80);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, Some(40), Some(50), Some(60), Some(70), Some(80)]
        );

        map.remove(4);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, None, Some(50), Some(60), Some(70), Some(80)]
        );
        map.remove(5);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, None, None, Some(60), Some(70), Some(80)]
        );
        map.remove(6);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, None, None, None, Some(70), Some(80)]
        );
        map.remove(7);
        assert_eq!(
            keys.map(|key| get(map, key)),
            [None, None, None, None, None, Some(80)]
        );
        map.remove(8);
        assert_eq!(keys.map(|key| get(map, key)), [None; 6]);
    }
}

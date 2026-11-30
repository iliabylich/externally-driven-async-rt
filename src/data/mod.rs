pub(crate) mod fd_hash_map;
pub(super) mod fd_tree;
pub(crate) mod indexed_min_heap;
pub(crate) mod pool;
pub(crate) mod queue;
pub(crate) mod ring_buffer;
pub(crate) mod type_erased_inline_future;
pub(crate) mod wake_queue;

const _: () = assert!(usize::BITS == 64, "only 64-bit targets are supported");

#[must_use]
const fn u32_to_usize(value: u32) -> usize {
    let [b0, b1, b2, b3] = value.to_le_bytes();
    usize::from_le_bytes([b0, b1, b2, b3, 0, 0, 0, 0])
}

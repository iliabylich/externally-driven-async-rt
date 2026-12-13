pub(crate) mod blob;
pub(crate) mod fd_hash_map;
pub(crate) mod indexed_min_heap;
pub(crate) mod object_pool;
pub(crate) mod queue;
pub(crate) mod ring_buffer;
pub(crate) mod type_erased_inline_future;
pub(crate) mod versioned_object_pool;
pub(crate) mod wake_queue;
pub(crate) mod waker_slot;

const _: () = assert!(usize::BITS == 64, "only 64-bit targets are supported");

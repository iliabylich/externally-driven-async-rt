use crate::{LoopStorage, selector::Selector};

type Storage = LoopStorage<(), 1, 1, 0, 0, 1, 1>;

#[test]
fn a_storage_can_only_be_claimed_once() {
    let mut storage = Storage::new();
    // SAFETY: every task and waker is dropped by the end of the test, before `storage`.
    assert!(unsafe { storage.claim(Selector::new().unwrap()) }.is_some());
    // SAFETY: every task and waker is dropped by the end of the test, before `storage`.
    assert!(unsafe { storage.claim(Selector::new().unwrap()) }.is_none());
}

#[test]
fn storage_can_be_built_at_runtime() {
    let _storage = Storage::new();
}

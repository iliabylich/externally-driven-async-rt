use crate::LoopStorage;

type Storage<'s> = LoopStorage<'s, (), 1, 1, 0, 0, 1, 1>;

#[test]
fn storage_can_be_built_at_runtime() {
    let _storage = Storage::new();
}

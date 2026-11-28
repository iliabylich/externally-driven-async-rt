use core::{cell::Cell, marker::PhantomData};

#[derive(Clone, Copy)]
#[must_use]
pub(crate) struct Claimed<'sel>(PhantomData<(Cell<&'sel ()>, *const ())>);

impl Claimed<'_> {
    /// # Safety
    ///
    /// Everything stored with the returned `Claimed` must be used and dropped only before `'sel`
    /// ends, and the memory it's stored in must not be moved or reused before it's dropped.
    pub(crate) const unsafe fn new() -> Self {
        Self(PhantomData)
    }
}

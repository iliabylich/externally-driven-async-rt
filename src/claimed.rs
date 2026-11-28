use core::{cell::Cell, marker::PhantomData};

#[derive(Clone, Copy)]
#[must_use]
pub(crate) struct Claimed<'s>(PhantomData<(Cell<&'s ()>, *const ())>);

impl Claimed<'_> {
    /// # Safety
    ///
    /// Everything stored with the returned `Claimed` must be used and dropped only before `'s`
    /// ends, and the memory it's stored in must not be moved or reused before it's dropped.
    pub(crate) const unsafe fn new() -> Self {
        Self(PhantomData)
    }
}

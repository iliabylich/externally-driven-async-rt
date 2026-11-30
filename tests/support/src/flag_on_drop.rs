use core::cell::Cell;

pub struct FlagOnDrop<'a>(&'a Cell<bool>);

impl<'a> FlagOnDrop<'a> {
    #[must_use]
    pub const fn new(flag: &'a Cell<bool>) -> Self {
        Self(flag)
    }
}

impl Drop for FlagOnDrop<'_> {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

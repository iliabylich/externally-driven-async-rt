use core::{cell::Cell, task::Waker};

pub(crate) trait WakerImpl: Clone {
    fn wake_by_ref(&self);
}

impl WakerImpl for Waker {
    fn wake_by_ref(&self) {
        Self::wake_by_ref(self);
    }
}

#[must_use]
pub(crate) struct WakerSlot<W: WakerImpl = Waker>(Cell<Option<W>>);

impl<W: WakerImpl> Default for WakerSlot<W> {
    fn default() -> Self {
        Self::new()
    }
}

impl<W: WakerImpl> WakerSlot<W> {
    pub(crate) const fn new() -> Self {
        Self(Cell::new(None))
    }

    pub(crate) fn store(&self, waker: &W) {
        if let Some(mut stored) = self.0.take() {
            stored.clone_from(waker);
            self.0.set(Some(stored));
        } else {
            let waker = waker.clone();
            self.0.set(Some(waker));
        }
    }

    pub(crate) fn wake_by_ref(&self) {
        if let Some(waker) = self.0.replace(None) {
            waker.wake_by_ref();
            self.0.set(Some(waker));
        }
    }

    pub(crate) const fn take(&self) -> Option<W> {
        self.0.replace(None)
    }

    pub(crate) fn drop(&self) {
        drop(self.take());
    }

    pub(crate) fn is_set(&self) -> bool {
        let waker = self.0.take();
        let is_set = waker.is_some();
        self.0.set(waker);
        is_set
    }
}

#[cfg(test)]
mod tests {
    use core::cell::Cell;

    use super::{WakerImpl, WakerSlot};

    #[derive(Clone)]
    struct CountingWaker<'a>(&'a Cell<u32>);

    impl WakerImpl for CountingWaker<'_> {
        fn wake_by_ref(&self) {
            self.0.update(|wakes| wakes + 1);
        }
    }

    #[test]
    fn full_test() {
        let a_wakes = Cell::new(0);
        let b_wakes = Cell::new(0);
        let a = CountingWaker(&a_wakes);
        let b = CountingWaker(&b_wakes);
        let slot = WakerSlot::new();

        assert!(!slot.is_set());
        slot.wake_by_ref();
        assert!(slot.take().is_none());

        slot.store(&a);
        assert!(slot.is_set());
        slot.wake_by_ref();
        slot.wake_by_ref();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 0]);
        assert!(slot.is_set());

        slot.store(&b);
        slot.wake_by_ref();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 1]);

        let waker = slot.take().unwrap();
        assert!(!slot.is_set());
        waker.wake_by_ref();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 2]);

        slot.store(&a);
        slot.drop();
        assert!(!slot.is_set());
        slot.wake_by_ref();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 2]);
    }
}

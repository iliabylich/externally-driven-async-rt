use core::{cell::Cell, task::Waker};

#[must_use]
pub(crate) struct WakerSlot(Cell<Option<Waker>>);

impl WakerSlot {
    pub(crate) const fn new() -> Self {
        Self(Cell::new(None))
    }

    pub(crate) fn store(&self, waker: &Waker) {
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

    pub(crate) const fn take(&self) -> Option<Waker> {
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
    use core::{
        cell::Cell,
        task::{RawWaker, RawWakerVTable, Waker},
    };

    use super::WakerSlot;

    const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, drop_waker);

    fn clone(ptr: *const ()) -> RawWaker {
        RawWaker::new(ptr, &VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        // SAFETY: `ptr` comes from `counting_waker`, whose caller keeps the `Cell<u32>` alive.
        let wakes = unsafe { &*ptr.cast::<Cell<u32>>() };
        wakes.update(|wakes| wakes + 1);
    }

    const fn drop_waker(_: *const ()) {}

    /// # Safety
    ///
    /// `wakes` must outlive the returned waker and all of its clones.
    unsafe fn counting_waker(wakes: &Cell<u32>) -> Waker {
        // SAFETY: the vtable only reads `wakes` through the pointer, which the caller keeps alive.
        unsafe { Waker::from_raw(RawWaker::new(core::ptr::from_ref(wakes).cast(), &VTABLE)) }
    }

    #[test]
    fn full_test() {
        let a_wakes = Cell::new(0);
        let b_wakes = Cell::new(0);
        // SAFETY: both counters are declared before the wakers and the slot, so they outlive them.
        let (a, b) = unsafe { (counting_waker(&a_wakes), counting_waker(&b_wakes)) };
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
        waker.wake();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 2]);

        slot.store(&a);
        slot.drop();
        assert!(!slot.is_set());
        slot.wake_by_ref();
        assert_eq!([a_wakes.get(), b_wakes.get()], [2, 2]);
    }
}

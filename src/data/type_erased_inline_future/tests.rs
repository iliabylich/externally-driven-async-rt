use core::{
    future::{Ready, ready},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};

use super::TypeErasedInlineFuture;
use crate::testing::{FlagOnDrop, claimed_forever};

#[test]
fn clearing_drops_the_future() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(claimed_forever(), FlagOnDrop::new(&DROPPED));
    inline.clear();
    assert!(DROPPED.load(Relaxed));
}

#[test]
fn replacing_the_future_drops_it_and_keeps_the_output() {
    static FUTURE_DROPPED: AtomicBool = AtomicBool::new(false);
    static OUTPUT_DROPPED: AtomicBool = AtomicBool::new(false);
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(claimed_forever(), ready(FlagOnDrop::new(&FUTURE_DROPPED)));
    // SAFETY: the inline future holds a `Ready<FlagOnDrop>` that nothing borrows.
    unsafe {
        inline
            .replace_future_with_output::<Ready<FlagOnDrop<'_>>>(FlagOnDrop::new(&OUTPUT_DROPPED));
    }
    assert!(FUTURE_DROPPED.load(Relaxed));
    assert!(!OUTPUT_DROPPED.load(Relaxed));
    inline.clear();
    assert!(OUTPUT_DROPPED.load(Relaxed));
}

#[test]
fn taking_the_output_moves_it_out() {
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(claimed_forever(), ready(1));
    // SAFETY: the inline future holds a `Ready<i32>` that nothing borrows, then its `i32` output.
    let output = unsafe {
        inline.replace_future_with_output::<Ready<i32>>(5);
        inline.take_output::<i32>()
    };
    assert_eq!(output, 5);
}

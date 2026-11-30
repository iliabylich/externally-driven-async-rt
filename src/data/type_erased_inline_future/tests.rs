use core::{
    future::ready,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    task::{Context, Poll, Waker},
};

use super::TypeErasedInlineFuture;
use crate::testing::FlagOnDrop;

#[test]
fn clearing_drops_the_future() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(FlagOnDrop::new(&DROPPED));
    inline.clear();
    assert!(DROPPED.load(Relaxed));
}

#[test]
fn finishing_drops_the_future() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(FlagOnDrop::new(&DROPPED));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert!(DROPPED.load(Relaxed));
    inline.clear();
}

#[test]
fn finishing_keeps_the_output_until_cleared() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(ready(FlagOnDrop::new(&DROPPED)));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert!(!DROPPED.load(Relaxed));
    inline.clear();
    assert!(DROPPED.load(Relaxed));
}

#[test]
fn taking_the_output_moves_it_out() {
    let inline = TypeErasedInlineFuture::<64>::empty();
    inline.write_future(ready(5));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    // SAFETY: the finished inline future holds the `i32` output of its `Ready<i32>`.
    let output = unsafe { inline.take_output::<i32>() };
    assert_eq!(output, 5);
}

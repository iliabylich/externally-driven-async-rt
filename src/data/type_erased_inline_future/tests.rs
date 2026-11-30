use core::{
    future::{Future, ready},
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed},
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
    let key = inline.write_future(ready(5));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert_eq!(inline.take_output(&key), 5);
}

#[test]
#[should_panic = "the future panics on poll"]
fn a_panicking_poll_can_still_be_cleared() {
    static DROPPED: AtomicBool = AtomicBool::new(false);

    struct PanicsOnPoll<'a> {
        _flag: FlagOnDrop<'a>,
    }

    impl Future for PanicsOnPoll<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            panic!("the future panics on poll");
        }
    }

    struct ClearOnUnwind<'a, 's>(&'a TypeErasedInlineFuture<'s, 64>);

    impl Drop for ClearOnUnwind<'_, '_> {
        fn drop(&mut self) {
            self.0.clear();
            assert!(DROPPED.load(Relaxed));
        }
    }

    let inline = TypeErasedInlineFuture::<64>::empty();
    let _key = inline.write_future(PanicsOnPoll {
        _flag: FlagOnDrop::new(&DROPPED),
    });
    let _clear = ClearOnUnwind(&inline);
    let _ = inline.poll(&mut Context::from_waker(Waker::noop()));
}

#[test]
#[should_panic = "the future panics on drop"]
fn a_panicking_drop_is_not_repeated() {
    static DROPS: AtomicU32 = AtomicU32::new(0);

    struct PanicsOnDrop;

    impl Future for PanicsOnDrop {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }
    }

    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Relaxed);
            panic!("the future panics on drop");
        }
    }

    struct ClearOnUnwind<'a, 's>(&'a TypeErasedInlineFuture<'s, 64>);

    impl Drop for ClearOnUnwind<'_, '_> {
        fn drop(&mut self) {
            self.0.clear();
            assert_eq!(DROPS.load(Relaxed), 1);
        }
    }

    let inline = TypeErasedInlineFuture::<64>::empty();
    let _key = inline.write_future(PanicsOnDrop);
    let _clear = ClearOnUnwind(&inline);
    inline.clear();
}

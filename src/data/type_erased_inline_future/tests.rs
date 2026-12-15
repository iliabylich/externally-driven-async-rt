use core::{
    cell::Cell,
    future::{Future, ready},
    pin::Pin,
    task::{Context, Poll, Waker},
};

use super::TypeErasedInlineFuture;

#[derive(Debug)]
struct FlagOnDrop<'a>(&'a Cell<bool>);

impl<'a> FlagOnDrop<'a> {
    fn new(flag: &'a Cell<bool>) -> Self {
        Self(flag)
    }
}

impl Drop for FlagOnDrop<'_> {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

impl Future for FlagOnDrop<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }
}

#[test]
fn clearing_drops_the_future() {
    let dropped = Cell::new(false);
    let inline = TypeErasedInlineFuture::<64>::default();
    inline.write_future(FlagOnDrop::new(&dropped));
    inline.clear();
    assert!(dropped.get());
}

#[test]
fn finishing_drops_the_future() {
    let dropped = Cell::new(false);
    let inline = TypeErasedInlineFuture::<64>::default();
    inline.write_future(FlagOnDrop::new(&dropped));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert!(dropped.get());
    inline.clear();
}

#[test]
fn finishing_keeps_the_output_until_cleared() {
    let dropped = Cell::new(false);
    let inline = TypeErasedInlineFuture::<64>::default();
    inline.write_future(ready(FlagOnDrop::new(&dropped)));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert!(!dropped.get());
    inline.clear();
    assert!(dropped.get());
}

#[test]
fn taking_the_output_moves_it_out() {
    let inline = TypeErasedInlineFuture::<64>::default();
    let key = inline.write_future(ready(5));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(inline.poll(&mut cx), Poll::Ready(()));
    assert_eq!(key.take_output(), 5);
}

#[test]
#[should_panic = "the future panics on poll"]
fn a_panicking_poll_can_still_be_cleared() {
    struct PanicsOnPoll<'a> {
        _flag: FlagOnDrop<'a>,
    }

    impl Future for PanicsOnPoll<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            panic!("the future panics on poll");
        }
    }

    struct ClearOnUnwind<'a, 's>(&'a TypeErasedInlineFuture<'s, 64>, &'a Cell<bool>);

    impl Drop for ClearOnUnwind<'_, '_> {
        fn drop(&mut self) {
            self.0.clear();
            assert!(self.1.get());
        }
    }

    let dropped = Cell::new(false);
    let inline = TypeErasedInlineFuture::<64>::default();
    let _key = inline.write_future(PanicsOnPoll {
        _flag: FlagOnDrop::new(&dropped),
    });
    let _clear = ClearOnUnwind(&inline, &dropped);
    let _ = inline.poll(&mut Context::from_waker(Waker::noop()));
}

#[test]
#[should_panic = "the future panics on drop"]
fn a_panicking_drop_is_not_repeated() {
    struct PanicsOnDrop<'a>(&'a Cell<u8>);

    impl Future for PanicsOnDrop<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }
    }

    impl Drop for PanicsOnDrop<'_> {
        fn drop(&mut self) {
            self.0.update(|drops| drops + 1);
            panic!("the future panics on drop");
        }
    }

    struct ClearOnUnwind<'a, 's>(&'a TypeErasedInlineFuture<'s, 64>, &'a Cell<u8>);

    impl Drop for ClearOnUnwind<'_, '_> {
        fn drop(&mut self) {
            self.0.clear();
            assert_eq!(self.1.get(), 1);
        }
    }

    let drops = Cell::new(0);
    let inline = TypeErasedInlineFuture::<64>::default();
    let _key = inline.write_future(PanicsOnDrop(&drops));
    let _clear = ClearOnUnwind(&inline, &drops);
    inline.clear();
}

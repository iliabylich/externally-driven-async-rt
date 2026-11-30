use core::{
    cell::Cell,
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use std::panic::catch_unwind;

use externally_driven_async_rt::{EventLoop, EventLoopError, LoopStorage};

type Storage<'s> = LoopStorage<'s, (), 1, 1, 64, 256, 1, 1>;
type Loop<'s> = EventLoop<'s, (), 1, 1, 64, 256, 1, 1>;
type LoopContext<'s> = externally_driven_async_rt::Context<'s, (), 1, 1, 64, 256, 1, 1>;

fn new_local_event_loop<'s, F, Fut>(
    storage: &'s mut Storage<'s>,
    f: F,
) -> Result<Loop<'s>, EventLoopError>
where
    F: FnOnce(LoopContext<'s>) -> Fut,
    Fut: Future<Output = ()> + 's,
{
    // SAFETY: every test in this file drops the loop before its storage, never leaks it, and lets
    // no waker outlive the storage.
    unsafe { EventLoop::new(storage, f) }
}

#[test]
fn a_panicking_drain_poisons_the_loop() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.notified().await;
        panic!("the root panics");
    })
    .unwrap();
    event_loop.notify().unwrap();
    let drained = catch_unwind(AssertUnwindSafe(|| {
        event_loop.drain_events_without_blocking()
    }));
    assert!(drained.is_err());
    for _ in 0..2 {
        assert_eq!(
            event_loop.drain_events_without_blocking(),
            Err(EventLoopError::Poisoned)
        );
    }
}

#[test]
fn dropping_a_poisoned_loop_drops_the_panicked_future() {
    struct FlagOnDrop<'a>(&'a Cell<bool>);

    impl Drop for FlagOnDrop<'_> {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    struct PanicsOnSecondPoll<'a> {
        waker: &'a Cell<Option<Waker>>,
        polled: bool,
        _flag: FlagOnDrop<'a>,
    }

    impl Future for PanicsOnSecondPoll<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let this = self.get_mut();
            assert!(!this.polled, "the root panics");
            this.polled = true;
            this.waker.set(Some(cx.waker().clone()));
            Poll::Pending
        }
    }

    let mut storage = Storage::new();
    let dropped = Cell::new(false);
    let waker = Cell::new(None);
    let mut event_loop = new_local_event_loop(&mut storage, |_| PanicsOnSecondPoll {
        waker: &waker,
        polled: false,
        _flag: FlagOnDrop(&dropped),
    })
    .unwrap();
    waker.take().unwrap().wake();
    let drained = catch_unwind(AssertUnwindSafe(|| {
        event_loop.drain_events_without_blocking()
    }));
    assert!(drained.is_err());
    assert!(!dropped.get());
    drop(event_loop);
    assert!(dropped.get());
}

#[test]
fn a_task_future_that_panics_in_drop_is_dropped_once() {
    struct PanicsOnDrop<'a>(&'a Cell<u32>);

    impl Future for PanicsOnDrop<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Ready(())
        }
    }

    impl Drop for PanicsOnDrop<'_> {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
            panic!("the task panics in drop");
        }
    }

    let mut storage = Storage::new();
    let drops = Cell::new(0);
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.notified().await;
        let _join = ctx.spawn(|_| PanicsOnDrop(&drops)).unwrap();
        core::future::pending::<()>().await;
    })
    .unwrap();
    event_loop.notify().unwrap();
    let drained = catch_unwind(AssertUnwindSafe(|| {
        event_loop.drain_events_without_blocking()
    }));
    assert!(drained.is_err());
    drop(event_loop);
    assert_eq!(drops.get(), 1);
}

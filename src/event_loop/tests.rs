use core::{
    cell::Cell,
    future::{pending, poll_fn},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    task::Poll,
};

use super::{EventLoop, EventLoopError};

use crate::{
    Context, LoopStorage,
    testing::{EventLoopTestingExt, FlagOnDrop, assert_yields},
};

const EVENTS: usize = 4;
const TASKS: usize = 2;
const TASK_SIZE: usize = 64;
const ROOT_TASK_SIZE: usize = 128;

type Storage<'s, E = u32> = LoopStorage<'s, E, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, 1, 1>;

#[test]
fn root_finishing_during_new_finishes_the_loop() {
    let mut storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        7
    })
    .unwrap();
    assert_yields!(event_loop.events(), [1]);
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(7))
    );
}

#[test]
fn draining_a_finished_loop_again_is_an_error() {
    let mut storage: Storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |_| 7).unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(7))
    );
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Err(EventLoopError::AlreadyFinished)
    );
    assert_eq!(event_loop.spin(), Err(EventLoopError::AlreadyFinished));
}

#[test]
fn spin_returns_the_output_of_the_root() {
    let mut storage: Storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |_| 7).unwrap();
    assert_eq!(event_loop.spin(), Ok(7));
}

#[test]
fn events_dispatched_during_new_are_queued() {
    let mut storage = Storage::new();
    let event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        ctx.dispatch(2).unwrap();
        pending::<()>().await;
    })
    .unwrap();
    assert_yields!(event_loop.events(), [1, 2]);
}

#[test]
fn root_finishing_inside_a_drain() {
    let mut storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        ctx.notified().await;
        ctx.dispatch(2).unwrap();
        ctx.dispatch(3).unwrap();
    })
    .unwrap();
    assert_yields!(event_loop.events(), [1]);

    event_loop.notify().unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(()))
    );
    assert_yields!(event_loop.events(), [2, 3]);
}

#[test]
fn root_progresses_across_drains() {
    let mut storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        for i in 0..=u32::MAX {
            ctx.notified().await;
            ctx.dispatch(i).unwrap();
        }
    })
    .unwrap();
    for i in 0..3 {
        event_loop.notify().unwrap();
        assert_eq!(
            event_loop.drain_events_without_blocking(),
            Ok(Poll::Pending)
        );
        assert_yields!(event_loop.events(), [i]);
    }
}

#[test]
fn two_loops_on_one_thread_are_independent() {
    let mut first_storage = Storage::new();
    let mut second_storage = Storage::new();
    let mut first = EventLoop::new_local(&mut first_storage, async |ctx| {
        ctx.notified().await;
        ctx.dispatch(1).unwrap();
    })
    .unwrap();
    let mut second = EventLoop::new_local(&mut second_storage, async |ctx| {
        ctx.notified().await;
        ctx.dispatch(2).unwrap();
    })
    .unwrap();

    first.notify().unwrap();
    assert_eq!(second.drain_events_without_blocking(), Ok(Poll::Pending));
    assert_eq!(first.drain_events_without_blocking(), Ok(Poll::Ready(())));
    assert_yields!(first.events(), [1]);
    assert_yields!(second.events(), []);
}

#[test]
fn dispatching_into_a_full_queue_returns_the_event() {
    let mut storage = Storage::new();
    let event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        for event in (0..).take(EVENTS) {
            ctx.dispatch(event).unwrap();
        }
        assert_eq!(ctx.dispatch(99), Err(99));
        pending::<()>().await;
    })
    .unwrap();
    assert_yields!(event_loop.events(), (0..).take(EVENTS));
}

#[test]
fn spawning_and_dispatching_from_drop_during_teardown() {
    struct SpawnOnDrop<'c, 'rx>(
        &'c Context<'rx, u32, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, 1, 1>,
    );

    impl Drop for SpawnOnDrop<'_, '_> {
        fn drop(&mut self) {
            let _ = self.0.spawn(async |ctx| ctx.dispatch(100).unwrap());
            self.0.dispatch(3).unwrap();
        }
    }

    let mut storage = Storage::new();
    let mut event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        let handle = ctx
            .spawn(async |ctx| {
                let _guard = SpawnOnDrop(&ctx);
                pending::<()>().await;
            })
            .unwrap();
        drop(handle);
        ctx.notified().await;
        ctx.dispatch(1).unwrap();
    })
    .unwrap();
    event_loop.notify().unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(()))
    );
    assert_yields!(event_loop.events(), [1, 3]);
}

#[test]
fn undrained_events_are_dropped_with_the_loop() {
    struct DispatchFlagOnDrop<'c, 's>(
        &'c Context<'s, FlagOnDrop<'static>, EVENTS, TASKS, TASK_SIZE, ROOT_TASK_SIZE, 1, 1>,
        &'static AtomicBool,
    );

    impl Drop for DispatchFlagOnDrop<'_, '_> {
        fn drop(&mut self) {
            self.0.dispatch(FlagOnDrop::new(self.1)).unwrap();
        }
    }

    static QUEUED: AtomicBool = AtomicBool::new(false);
    static DISPATCHED_WHILE_DROPPING: AtomicBool = AtomicBool::new(false);
    let mut storage: Storage<FlagOnDrop<'static>> = Storage::new();
    let event_loop = EventLoop::new_local(&mut storage, async |ctx| {
        ctx.dispatch(FlagOnDrop::new(&QUEUED)).unwrap();
        let handle = ctx
            .spawn(async |ctx| {
                let _guard = DispatchFlagOnDrop(&ctx, &DISPATCHED_WHILE_DROPPING);
                pending::<()>().await;
            })
            .unwrap();
        drop(handle);
        pending::<()>().await;
    })
    .unwrap();
    assert!(!QUEUED.load(Relaxed));
    drop(event_loop);
    assert!(QUEUED.load(Relaxed));
    assert!(DISPATCHED_WHILE_DROPPING.load(Relaxed));
}

#[test]
fn waking_after_the_loop_is_gone_is_harmless() {
    let mut storage: Storage = Storage::new();
    let escaped = Cell::new(None);
    {
        let event_loop = EventLoop::new_local(&mut storage, async |_| {
            poll_fn(|cx| {
                escaped.set(Some(cx.waker().clone()));
                Poll::<()>::Pending
            })
            .await;
        });
        drop(event_loop);
    }
    escaped.take().unwrap().wake();
}

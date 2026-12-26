use core::{
    cell::{Cell, RefCell},
    future::{pending, poll_fn},
    mem::MaybeUninit,
    task::Poll,
    time::Duration,
};
use std::time::Instant;

use e2e::{
    CONFIG, EVENTS, LoopContext, STORAGE_SIZE, Storage, is_readable_now, new_local_event_loop,
};
use externally_driven_async_rt::EventLoopError;
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fd::AsFd,
};

fn becomes_readable(fd: impl AsFd) -> bool {
    let timeout = Timespec {
        tv_sec: 1,
        tv_nsec: 0,
    };
    poll(&mut [PollFd::new(&fd, PollFlags::IN)], Some(&timeout)) == Ok(1)
}

#[test]
fn an_idle_loop_is_not_readable_and_drains_to_nothing() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop =
        new_local_event_loop(&mut storage, async |_| pending::<()>().await).unwrap();
    assert!(!is_readable_now(&event_loop));
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );
    assert_eq!(event_loop.events().count(), 0);
}

#[test]
fn events_dispatched_during_new_are_queued() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        ctx.dispatch(2).unwrap();
        pending::<()>().await;
    })
    .unwrap();
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn dispatching_into_a_full_queue_returns_the_event() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        for _ in 0..EVENTS {
            ctx.dispatch(1).unwrap();
        }
        ctx.dispatch(2)
    })
    .unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(Err(2)))
    );
}

#[test]
fn a_root_finishing_during_new_finishes_the_loop() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        7
    })
    .unwrap();
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1]);
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(7))
    );
}

#[test]
fn a_root_finishing_during_new_makes_the_loop_readable() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |_| 7).unwrap();
    assert!(becomes_readable(&event_loop));
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(7))
    );
}

#[test]
fn events_dispatched_during_new_make_the_loop_readable_until_it_is_drained() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.dispatch(1).unwrap();
        pending::<()>().await;
    })
    .unwrap();
    assert!(becomes_readable(&event_loop));
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1]);
    assert!(!is_readable_now(&event_loop));
}

#[test]
fn a_root_finishing_inside_a_drain_returns_its_output() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.notified().await;
        ctx.dispatch(1).unwrap();
        7
    })
    .unwrap();
    event_loop.notify().unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(7))
    );
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1]);
}

#[test]
fn draining_a_finished_loop_again_is_an_error() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |_| 7).unwrap();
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
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |_| 7).unwrap();
    assert_eq!(event_loop.spin(), Ok(7));
}

#[test]
fn spin_blocks_until_a_sleep_finishes() {
    let period = Duration::from_millis(20);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.sleep(period).await.unwrap();
    })
    .unwrap();
    let start = Instant::now();
    assert_eq!(event_loop.spin(), Ok(()));
    assert!(start.elapsed() >= period);
}

#[test]
fn spin_drops_events_after_every_drain() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.sleep(Duration::from_millis(1)).await.unwrap();
        let first_drain = (0..EVENTS).all(|_| ctx.dispatch(1).is_ok());
        ctx.sleep(Duration::from_millis(1)).await.unwrap();
        let second_drain = (0..EVENTS).all(|_| ctx.dispatch(1).is_ok());
        (first_drain, second_drain)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((true, true)));
}

#[test]
fn relative_sleeps_to_absolute_deadlines_do_not_drift() {
    let period = Duration::from_millis(10);
    let woken = RefCell::new(Vec::new());
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let start = Instant::now();
        let mut next = start;
        for i in 0..5 {
            next += period;
            ctx.sleep(next.saturating_duration_since(Instant::now()))
                .await
                .unwrap();
            woken.borrow_mut().push(i);
        }
        start.elapsed()
    })
    .unwrap();
    let elapsed = event_loop.spin().unwrap();
    assert_eq!(*woken.borrow(), [0, 1, 2, 3, 4]);
    assert!(elapsed >= 5 * period);
}

#[test]
fn two_loops_on_one_thread_are_independent() {
    let mut first_blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut first_storage = Storage::new(CONFIG, &mut first_blob).unwrap();
    let mut second_blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut second_storage = Storage::new(CONFIG, &mut second_blob).unwrap();
    let mut first = new_local_event_loop(&mut first_storage, async |ctx| {
        ctx.notified().await;
    })
    .unwrap();
    let mut second = new_local_event_loop(&mut second_storage, async |ctx| {
        ctx.notified().await;
    })
    .unwrap();
    first.notify().unwrap();
    assert_eq!(second.drain_events_without_blocking(), Ok(Poll::Pending));
    assert_eq!(first.drain_events_without_blocking(), Ok(Poll::Ready(())));
}

#[test]
fn dispatching_from_a_drop_during_teardown_queues_the_event() {
    struct DispatchOnDrop<'s>(LoopContext<'s>);

    impl Drop for DispatchOnDrop<'_> {
        fn drop(&mut self) {
            self.0.dispatch(2).unwrap();
        }
    }

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];

    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(
            ctx.spawn(async |ctx| {
                let _guard = DispatchOnDrop(ctx);
                pending::<()>().await;
            })
            .unwrap(),
        );
        ctx.notified().await;
        ctx.dispatch(1).unwrap();
    })
    .unwrap();
    event_loop.notify().unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(()))
    );
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn waking_after_the_loop_is_gone_is_harmless() {
    let escaped = Cell::new(None);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let event_loop = new_local_event_loop(&mut storage, async |_| {
        poll_fn(|cx| {
            escaped.set(Some(cx.waker().clone()));
            Poll::<()>::Pending
        })
        .await;
    })
    .unwrap();
    drop(event_loop);
    escaped.take().unwrap().wake();
}

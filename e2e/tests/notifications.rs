use core::{mem::MaybeUninit, task::Poll};

use e2e::{CONFIG, STORAGE_SIZE, Storage, is_readable_now, new_local_event_loop};

#[test]
fn notifying_makes_the_loop_readable_until_it_is_drained() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        loop {
            ctx.notified().await;
        }
    })
    .unwrap();
    assert!(!is_readable_now(&event_loop));
    event_loop.notify().unwrap();
    assert!(is_readable_now(&event_loop));
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );
    assert!(!is_readable_now(&event_loop));
}

#[test]
fn every_notify_wakes_the_waiter_on_the_next_drain() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        for i in 1..=u32::MAX {
            ctx.notified().await;
            ctx.dispatch(i).unwrap();
        }
    })
    .unwrap();
    for expected in [1, 2] {
        event_loop.notify().unwrap();
        assert_eq!(
            event_loop.drain_events_without_blocking(),
            Ok(Poll::Pending)
        );
        assert_eq!(event_loop.events().collect::<Vec<_>>(), [expected]);
    }
}

#[test]
fn notifications_before_a_drain_coalesce() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        for i in 1..=u32::MAX {
            ctx.notified().await;
            ctx.dispatch(i).unwrap();
        }
    })
    .unwrap();
    for _ in 0..3 {
        event_loop.notify().unwrap();
    }
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1]);
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );
    assert_eq!(event_loop.events().count(), 0);
}

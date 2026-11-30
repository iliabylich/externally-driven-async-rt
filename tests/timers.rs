use core::{
    cell::{Cell, RefCell},
    future::{pending, ready},
    pin::{Pin, pin},
    time::Duration,
};

use externally_driven_async_rt::{MaybeTimedOut, NotEnoughResources};
use test_support::{FlagOnDrop, Storage, TIMERS, new_local_event_loop, poll_once};

const LONG: Duration = Duration::from_secs(3600);

#[test]
fn sleeps_finish_in_deadline_order() {
    let finished = RefCell::new(Vec::new());
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let handles = [30, 10, 20].map(|ms| {
            let finished = &finished;
            ctx.spawn(async move |ctx| {
                ctx.sleep(Duration::from_millis(ms)).await.unwrap();
                finished.borrow_mut().push(ms);
            })
            .unwrap()
        });
        for handle in handles {
            handle.await;
        }
    })
    .unwrap();
    event_loop.spin().unwrap();
    assert_eq!(*finished.borrow(), [10, 20, 30]);
}

#[test]
fn a_zero_sleep_is_ready_without_a_free_timer() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut held = core::array::from_fn::<_, TIMERS, _>(|_| ctx.sleep(LONG));
        for sleep in &mut held {
            poll_once(Pin::new(sleep)).await;
        }
        ctx.sleep(Duration::ZERO).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
}

#[test]
fn sleeping_without_a_free_timer_fails() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut held = core::array::from_fn::<_, TIMERS, _>(|_| ctx.sleep(LONG));
        for sleep in &mut held {
            poll_once(Pin::new(sleep)).await;
        }
        ctx.sleep(Duration::from_millis(1)).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Err(NotEnoughResources::Timers)));
}

#[test]
fn dropping_a_pending_sleep_frees_its_timer() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut held = core::array::from_fn::<_, { TIMERS - 1 }, _>(|_| ctx.sleep(LONG));
        for sleep in &mut held {
            poll_once(Pin::new(sleep)).await;
        }
        poll_once(pin!(ctx.sleep(LONG))).await;
        ctx.sleep(Duration::from_millis(1)).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
}

#[test]
fn a_finished_sleep_frees_its_timer() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut held = core::array::from_fn::<_, { TIMERS - 1 }, _>(|_| ctx.sleep(LONG));
        for sleep in &mut held {
            poll_once(Pin::new(sleep)).await;
        }
        ctx.sleep(Duration::from_millis(1)).await.unwrap();
        ctx.sleep(Duration::from_millis(1)).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
}

#[test]
fn a_future_finishing_before_its_timeout_wins() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.timeout(LONG, ctx.sleep(Duration::from_millis(5))).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(MaybeTimedOut::Completed(Ok(())))));
}

#[test]
fn an_elapsed_timeout_drops_the_future() {
    let dropped = Cell::new(false);
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let result = ctx
            .timeout(Duration::from_millis(5), async {
                let _flag = FlagOnDrop::new(&dropped);
                pending::<()>().await;
            })
            .await;
        (result, dropped.get())
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((Ok(MaybeTimedOut::Timeout), true)));
}

#[test]
fn a_ready_future_beats_a_zero_timeout() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.timeout(Duration::ZERO, ready(1)).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(MaybeTimedOut::Completed(1))));
}

#[test]
fn dropping_a_pending_timeout_frees_its_timer() {
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut held = core::array::from_fn::<_, { TIMERS - 1 }, _>(|_| ctx.sleep(LONG));
        for sleep in &mut held {
            poll_once(Pin::new(sleep)).await;
        }
        poll_once(pin!(ctx.timeout(LONG, pending::<()>()))).await;
        ctx.sleep(Duration::from_millis(1)).await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
}

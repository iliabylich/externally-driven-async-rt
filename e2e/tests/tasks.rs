use core::{
    cell::Cell,
    future::{Future, pending, poll_fn},
    mem::MaybeUninit,
    pin::{Pin, pin},
    task::{Poll, Waker},
    time::Duration,
};

use e2e::{
    CONFIG, FlagOnDrop, LoopContext, STORAGE_SIZE, Storage, TASK_SIZE, TASKS, new_local_event_loop,
    poll_once,
};
use externally_driven_async_rt::{NotEnoughResources, SlotWaiterTakenError};

const TICK: Duration = Duration::from_millis(1);

fn counting(polls: &Cell<u32>) -> impl Future<Output = ()> + '_ {
    poll_fn(move |_| {
        polls.set(polls.get() + 1);
        Poll::Pending
    })
}

fn capturing_waker(waker: &Cell<Option<Waker>>) -> impl Future<Output = ()> + '_ {
    poll_fn(move |cx| {
        waker.set(Some(cx.waker().clone()));
        Poll::Ready(())
    })
}

#[test]
fn awaiting_a_join_handle_returns_the_output_of_the_task() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.spawn(async |ctx| {
            ctx.sleep(TICK).await.unwrap();
            5
        })
        .unwrap()
        .await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(5));
}

#[test]
fn joining_a_finished_task_returns_its_output() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let handle = ctx.spawn(async |_| 5).unwrap();
        ctx.sleep(TICK).await.unwrap();
        handle.await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(5));
}

#[test]
fn a_task_can_spawn_and_join_a_task() {
    let step = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let step = &step;
        ctx.spawn(async move |ctx| {
            ctx.spawn(async move |_| step.replace(step.get() + 1))
                .unwrap()
                .await;
            step.replace(step.get() + 1)
        })
        .unwrap()
        .await;
        step.get()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(2));
}

#[test]
fn a_task_woken_during_its_poll_is_polled_again_in_the_same_drain() {
    let polls = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let _event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _task = ctx
            .spawn(async |_| {
                poll_fn(|cx| {
                    polls.set(polls.get() + 1);
                    if polls.get() < 3 {
                        cx.waker().wake_by_ref();
                    }
                    Poll::<()>::Pending
                })
                .await;
            })
            .unwrap();
        pending::<()>().await;
    })
    .unwrap();
    assert_eq!(polls.get(), 3);
}

#[test]
fn a_task_spawned_during_a_poll_runs_in_the_same_drain() {
    let polls = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let _event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _task = ctx
            .spawn(async |ctx| {
                let _child = ctx.spawn(async |_| counting(&polls).await).unwrap();
                pending::<()>().await;
            })
            .unwrap();
        pending::<()>().await;
    })
    .unwrap();
    assert_eq!(polls.get(), 1);
}

#[test]
fn a_finishing_root_stops_polling_woken_tasks() {
    let polls = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(ctx.spawn(async |_| counting(&polls).await).unwrap());
    })
    .unwrap();
    assert_eq!(polls.get(), 0);
    assert_eq!(event_loop.spin(), Ok(()));
}

#[test]
fn dropping_a_join_handle_detaches_the_task() {
    let ran = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(
            ctx.spawn(async |ctx| {
                ctx.sleep(TICK).await.unwrap();
                ran.set(true);
            })
            .unwrap(),
        );
        ctx.sleep(5 * TICK).await.unwrap();
        ran.get()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn a_detached_task_frees_its_slot_when_it_finishes() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        for _ in 0..TASKS {
            drop(ctx.spawn(async |_| ()).unwrap());
        }
        ctx.sleep(TICK).await.unwrap();
        (0..TASKS).all(|_| ctx.spawn(async |_| ()).is_ok())
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn a_finished_task_keeps_its_slot_until_joined() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let [first, _rest @ ..] =
            core::array::from_fn::<_, TASKS, _>(|_| ctx.spawn(async |_| ()).unwrap());
        ctx.sleep(TICK).await.unwrap();
        let while_unjoined = ctx.spawn(async |_| ()).err();
        first.await;
        let after_join = ctx.spawn(async |_| ()).err();
        (while_unjoined, after_join)
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok((Some(NotEnoughResources::Tasks), None))
    );
}

#[test]
fn dropping_the_join_handle_of_a_finished_task_drops_its_output() {
    let dropped = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let handle = ctx.spawn(async |_| FlagOnDrop::new(&dropped)).unwrap();
        ctx.sleep(TICK).await.unwrap();
        let before = dropped.get();
        drop(handle);
        (before, dropped.get())
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((false, true)));
}

#[test]
fn an_unjoined_output_is_dropped_when_the_root_finishes() {
    let dropped = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let handle = ctx.spawn(async |_| FlagOnDrop::new(&dropped)).unwrap();
        ctx.sleep(TICK).await.unwrap();
        Some(handle)
    })
    .unwrap();
    let handle = event_loop.spin().unwrap();
    assert!(dropped.get());
    drop(handle);
}

#[test]
fn tasks_left_running_are_dropped_when_the_root_finishes() {
    let dropped = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(
            ctx.spawn(async |_| {
                let _flag = FlagOnDrop::new(&dropped);
                pending::<()>().await;
            })
            .unwrap(),
        );
        ctx.sleep(TICK).await.unwrap();
        dropped.get()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(false));
    assert!(dropped.get());
}

#[test]
fn a_task_spawned_while_tasks_are_dropped_is_dropped_too() {
    struct SpawnOnDrop<'a: 's, 's> {
        ctx: LoopContext<'s>,
        spawned: &'a Cell<bool>,
        dropped: &'a Cell<bool>,
    }

    impl<'a: 's, 's> Drop for SpawnOnDrop<'a, 's> {
        fn drop(&mut self) {
            let dropped = self.dropped;
            let spawned = self.ctx.spawn(move |_| {
                let flag = FlagOnDrop::new(dropped);
                async move {
                    let _flag = flag;
                    pending::<()>().await;
                }
            });
            self.spawned.set(spawned.is_ok());
        }
    }

    let spawned = Cell::new(false);
    let dropped = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(
            ctx.spawn(async |ctx| {
                let _guard = SpawnOnDrop {
                    ctx,
                    spawned: &spawned,
                    dropped: &dropped,
                };
                pending::<()>().await;
            })
            .unwrap(),
        );
        ctx.sleep(TICK).await.unwrap();
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(()));
    assert!(spawned.get());
    assert!(dropped.get());
}

#[test]
fn spawning_into_a_full_pool_drops_the_future_unpolled() {
    let dropped = Cell::new(false);
    let polled = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let polled = &polled;
        let _held = core::array::from_fn::<_, TASKS, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        ctx.spawn(|_| {
            let flag = FlagOnDrop::new(&dropped);
            async move {
                let _flag = flag;
                polled.set(true);
            }
        })
        .err()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Some(NotEnoughResources::Tasks)));
    assert!(dropped.get());
    assert!(!polled.get());
}

#[test]
fn full_size_tasks_in_neighbouring_slots_do_not_overlap() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let handles = core::array::from_fn::<_, TASKS, _>(|idx| {
            let byte = u8::try_from(idx).unwrap();
            let data = [byte; TASK_SIZE - 136];
            ctx.spawn(async move |ctx| {
                ctx.sleep(TICK).await.unwrap();
                data.iter().all(|b| *b == byte)
            })
            .unwrap()
        });
        let mut intact = true;
        for handle in handles {
            intact &= handle.await;
        }
        intact
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn a_root_bigger_than_a_task_fits() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let data = [3u8; 3 * TASK_SIZE];
        ctx.spawn(async |_| ()).unwrap().await;
        data.iter().all(|byte| *byte == 3)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn futures_of_exactly_task_size_fit() {
    struct Exact([u8; TASK_SIZE]);

    impl Future for Exact {
        type Output = u8;

        fn poll(self: Pin<&mut Self>, _: &mut core::task::Context<'_>) -> Poll<u8> {
            Poll::Ready(self.0[TASK_SIZE - 1])
        }
    }

    #[repr(align(16))]
    struct Aligned([u8; TASK_SIZE]);

    impl Future for Aligned {
        type Output = u8;

        fn poll(self: Pin<&mut Self>, _: &mut core::task::Context<'_>) -> Poll<u8> {
            Poll::Ready(self.0[0])
        }
    }

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];

    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let exact = ctx.spawn(|_| Exact([1; TASK_SIZE])).unwrap().await;
        let aligned = ctx.spawn(|_| Aligned([2; TASK_SIZE])).unwrap().await;
        (exact, aligned)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((1, 2)));
}

#[test]
fn a_stale_wake_of_a_freed_slot_is_harmless() {
    let stale = Cell::new(None);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        ctx.spawn(async |_| capturing_waker(&stale).await)
            .unwrap()
            .await;
        stale.take().unwrap().wake();
        ctx.sleep(TICK).await.unwrap();
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(()));
}

#[test]
fn a_stale_wake_of_a_reused_slot_polls_its_new_task() {
    let stale = Cell::new(None);
    let polls = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, { TASKS - 1 }, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        ctx.spawn(async |_| capturing_waker(&stale).await)
            .unwrap()
            .await;
        let _reused = ctx.spawn(async |_| counting(&polls).await).unwrap();
        ctx.sleep(TICK).await.unwrap();
        stale.take().unwrap().wake();
        ctx.sleep(TICK).await.unwrap();
        polls.get()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(2));
}

#[test]
fn a_stale_wake_of_a_reserved_slot_is_skipped() {
    let stale = Cell::new(None);
    let polls = Cell::new(0_u32);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, { TASKS - 1 }, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        ctx.spawn(async |_| capturing_waker(&stale).await)
            .unwrap()
            .await;
        let reservation = ctx.reserve_task().await.unwrap();
        stale.take().unwrap().wake();
        ctx.sleep(TICK).await.unwrap();
        let _reused = reservation.spawn(async |_| counting(&polls).await);
        ctx.sleep(TICK).await.unwrap();
        polls.get()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(1));
}

#[test]
fn reserving_waits_until_a_task_finishes() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, { TASKS - 1 }, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        drop(
            ctx.spawn(async |ctx| ctx.sleep(5 * TICK).await.unwrap())
                .unwrap(),
        );
        ctx.reserve_task().await.is_ok()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn a_second_waiting_reserve_fails() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, TASKS, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        let mut first = pin!(ctx.reserve_task());
        poll_once(first.as_mut()).await;
        ctx.reserve_task().await.err()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Some(SlotWaiterTakenError)));
}

#[test]
fn dropping_a_reservation_wakes_the_waiting_reserve() {
    let reserved = Cell::new(false);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, { TASKS - 2 }, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        let reservation = ctx.reserve_task().await.unwrap();
        let _waiter = ctx
            .spawn(async |ctx| {
                let _reservation = ctx.reserve_task().await.unwrap();
                reserved.set(true);
                pending::<()>().await;
            })
            .unwrap();
        ctx.sleep(TICK).await.unwrap();
        let before = reserved.get();
        drop(reservation);
        ctx.sleep(TICK).await.unwrap();
        (before, reserved.get())
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((false, true)));
}

#[test]
fn a_reserved_slot_is_not_handed_to_spawn() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held = core::array::from_fn::<_, { TASKS - 1 }, _>(|_| {
            ctx.spawn(async |_| pending::<()>().await).unwrap()
        });
        let _reservation = ctx.reserve_task().await.unwrap();
        ctx.spawn(async |_| ()).err()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Some(NotEnoughResources::Tasks)));
}

#[test]
fn a_task_spawned_into_a_reservation_gets_a_working_context() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let reservation = ctx.reserve_task().await.unwrap();
        reservation
            .spawn(async |ctx| {
                ctx.sleep(TICK).await.unwrap();
                7
            })
            .await
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(7));
}

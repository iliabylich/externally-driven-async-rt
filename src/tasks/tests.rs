use core::{
    cell::Cell,
    future::{Future, poll_fn, ready},
    pin::pin,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    task::{Context, Poll, Waker},
};

use crate::{
    claimed::Claimed,
    tasks::{Ran, SlotWaiterTakenError, TaskId, Tasks},
    testing::{FlagOnDrop, TasksScope, counting_waker},
};

fn contains<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>(
    tasks: &Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    id: TaskId<TASK_SIZE>,
) -> bool {
    let Some(entry) = tasks.pool.get_versioned(id) else {
        return false;
    };
    entry.has_task()
}

fn waker<const TASKS: usize, const TASK_SIZE: usize, const ROOT_TASK_SIZE: usize>(
    tasks: &Tasks<TASKS, TASK_SIZE, ROOT_TASK_SIZE>,
    id: TaskId<TASK_SIZE>,
) -> Waker {
    tasks.queue.waker(id.idx)
}

#[test]
fn dropping_a_task_drops_its_future_and_finishes_it() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (id, _join) = tasks
        .spawn_task(claimed, FlagOnDrop::new(&DROPPED))
        .unwrap();
    assert!(contains(tasks, id));
    tasks.drop_all();
    assert!(DROPPED.load(Relaxed));
    assert!(!contains(tasks, id));
    assert_eq!(tasks.pool.iter().count(), 0);
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert_eq!(tasks.queue.pop(), None);
}

#[test]
fn finished_task_id_never_matches_a_reused_slot() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (first, _) = tasks.spawn_task(claimed, async {}).unwrap();
    tasks.drop_all();
    let (second, _) = tasks.spawn_task(claimed, async {}).unwrap();
    assert_ne!(first, second);
    assert!(!contains(tasks, first));
}

#[test]
fn a_task_spawned_while_one_is_dropped_gets_another_slot() {
    struct SpawnOnDrop<'sel> {
        tasks: &'sel Tasks<2, 1024, 0>,
        claimed: Claimed<'sel>,
        id: TaskId<1024>,
    }

    impl Drop for SpawnOnDrop<'_> {
        fn drop(&mut self) {
            assert!(!contains(self.tasks, self.id));
            let (spawned, _) = self.tasks.spawn_task(self.claimed, async {}).unwrap();
            assert_ne!(spawned.idx, self.id.idx);
        }
    }

    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();

    let (id, entry) = tasks.pool.alloc().unwrap();
    let spawn_on_drop = SpawnOnDrop { tasks, claimed, id };
    let _join = tasks.spawn_reserved(claimed, id, entry, async move {
        let _spawn_on_drop = spawn_on_drop;
    });
    tasks.drop_all();
    assert_eq!(tasks.pool.iter().count(), 0);
}

#[test]
fn full_size_futures_in_neighbouring_slots_do_not_overlap() {
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let ids = [1u8, 2].map(|byte| {
        let data = [byte; 1024 - 16];
        tasks
            .spawn_task(claimed, async move {
                assert!(data.iter().all(|b| *b == byte));
            })
            .unwrap()
            .0
    });
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert!(ids.iter().all(|id| !contains(tasks, *id)));
}

#[test]
fn root_region_holds_a_root_bigger_than_a_slab_block() {
    struct BigRoot<'a> {
        data: [u8; 9000],
        _flag: FlagOnDrop<'a>,
    }

    impl Future for BigRoot<'_> {
        type Output = ();

        fn poll(self: core::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            assert!(self.data.iter().all(|byte| *byte == 3));
            Poll::Pending
        }
    }

    static DROPPED: AtomicBool = AtomicBool::new(false);
    let tasks = &Tasks::<2, 1024, 9216>::new();
    let (scope, root) = TasksScope::new(tasks);
    let claimed = scope.claimed();

    let big_root = BigRoot {
        data: [3; 9000],
        _flag: FlagOnDrop::new(&DROPPED),
    };
    tasks.spawn_root(root, claimed, big_root);
    let _ = tasks.spawn_task(claimed, async {}).unwrap();
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert!(tasks.root.has_task());
    assert!(!DROPPED.load(Relaxed));
    tasks.drop_all();
    assert!(DROPPED.load(Relaxed));
}

fn counting(polls: &Cell<u32>) -> impl Future<Output = ()> {
    poll_fn(move |_| {
        polls.set(polls.get() + 1);
        Poll::<()>::Pending
    })
}

#[test]
fn a_stale_wake_of_a_freed_slot_polls_nothing() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (id, _join) = tasks.spawn_task(claimed, async {}).unwrap();
    let waker = waker(tasks, id);
    let _ = tasks.run_ready();
    waker.wake();
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert_eq!(tasks.queue.pop(), None);
}

#[test]
fn a_stale_wake_of_a_reserved_slot_is_skipped() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (id, join) = tasks.spawn_task(claimed, async {}).unwrap();
    drop(join);
    let waker = waker(tasks, id);
    let _ = tasks.run_ready();
    let (id, entry) = tasks.pool.alloc().unwrap();
    waker.wake();
    assert_eq!(tasks.run_ready(), Ran::Progress);
    let _join = tasks.spawn_reserved(claimed, id, entry, counting(&polls));
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 1);
}

#[test]
fn a_stale_wake_of_a_reused_slot_polls_its_new_task() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (id, join) = tasks.spawn_task(claimed, async {}).unwrap();
    drop(join);
    let waker = waker(tasks, id);
    let _ = tasks.run_ready();
    let _ = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    let _ = tasks.run_ready();
    waker.wake();
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 2);
}

#[test]
fn task_woken_during_its_poll_is_polled_again_in_the_same_run() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let _ = tasks
        .spawn_task(claimed, {
            poll_fn(|cx| {
                polls.set(polls.get() + 1);
                if polls.get() < 3 {
                    cx.waker().wake_by_ref();
                }
                Poll::<()>::Pending
            })
        })
        .unwrap();
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 3);
}

#[test]
fn task_spawned_during_a_poll_runs_in_the_same_run() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let child = counting(&polls);
    let _ = tasks
        .spawn_task(claimed, async move {
            let _ = tasks.spawn_task(claimed, child).unwrap();
        })
        .unwrap();
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 1);
}

#[test]
fn join_waiter_is_woken_when_the_task_finishes() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (waiter, _) = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    let mut join = pin!(tasks.spawn(claimed, ready(())).unwrap());
    let waker = waker(tasks, waiter);
    assert_eq!(
        join.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Pending
    );
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 2);
}

#[test]
fn root_finishing_stops_the_run() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 64>::new();
    let (scope, root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    tasks.spawn_root(root, claimed, async {});
    let _ = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    assert_eq!(tasks.run_ready(), Ran::RootFinished);
    assert_eq!(polls.get(), 0);
    assert!(!tasks.root.has_task());
}

#[test]
fn releasing_a_slot_wakes_the_slot_waiter() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (waiter, _) = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    let _ = tasks.run_ready();
    tasks.slot_waiter.store(&waker(tasks, waiter));
    let (id, entry) = tasks.pool.alloc().unwrap();
    tasks.free(id, entry);
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 2);
    assert!(tasks.slot_waiter.is_set());
}

#[test]
fn finishing_a_task_wakes_the_slot_waiter() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let (waiter, _) = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    let _ = tasks.run_ready();
    tasks.slot_waiter.store(&waker(tasks, waiter));
    drop(tasks.spawn(claimed, async {}).unwrap());
    let _ = tasks.run_ready();
    assert_eq!(polls.get(), 2);
}

#[test]
fn join_is_pending_until_the_task_finishes() {
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    let mut join = pin!(tasks.spawn(claimed, ready(5)).unwrap());
    assert_eq!(join.as_mut().poll(&mut cx), Poll::Pending);
    let _ = tasks.run_ready();
    assert_eq!(join.as_mut().poll(&mut cx), Poll::Ready(5));
}

#[test]
fn joining_a_finished_task_resolves_immediately() {
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    let join = tasks.spawn(claimed, ready(5)).unwrap();
    let _ = tasks.run_ready();
    assert_eq!(pin!(join).poll(&mut cx), Poll::Ready(5));
}

#[test]
fn a_finished_task_keeps_its_slot_until_joined() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    let join = tasks.spawn(claimed, ready(())).unwrap();
    let _ = tasks.run_ready();
    assert!(tasks.pool.alloc().is_none());
    assert_eq!(pin!(join).poll(&mut cx), Poll::Ready(()));
    assert_eq!(tasks.pool.iter().count(), 0);
}

#[test]
fn dropping_a_polled_join_drops_its_join_waiter() {
    let drops = Cell::new(0);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    {
        let waker = counting_waker(&drops);
        let mut cx = Context::from_waker(&waker);
        let mut join = pin!(tasks.spawn(claimed, ready(())).unwrap());
        assert_eq!(join.as_mut().poll(&mut cx), Poll::Pending);
    }
    assert_eq!(drops.get(), 2);
}

#[test]
fn dropping_a_join_detaches_the_task() {
    let ran = Cell::new(false);
    let tasks = &Tasks::<2, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    let join = tasks.spawn(claimed, async { ran.set(true) }).unwrap();
    assert_eq!(pin!(join).poll(&mut cx), Poll::Pending);
    let _ = tasks.run_ready();
    assert!(ran.get());
    assert_eq!(tasks.pool.iter().count(), 0);
}

#[test]
fn dropping_an_unpolled_join_detaches_the_task() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    drop(tasks.spawn(claimed, async {}).unwrap());
    let _ = tasks.run_ready();
    assert_eq!(tasks.pool.iter().count(), 0);
}

#[test]
fn dropping_the_join_of_a_finished_task_drops_its_output() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let join = tasks
        .spawn(claimed, async { [FlagOnDrop::new(&DROPPED)] })
        .unwrap();
    let _ = tasks.run_ready();
    assert!(!DROPPED.load(Relaxed));
    drop(join);
    assert!(DROPPED.load(Relaxed));
    assert_eq!(tasks.pool.iter().count(), 0);
}

#[test]
fn dropping_all_drops_unjoined_outputs() {
    static DROPPED: AtomicBool = AtomicBool::new(false);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let _join = tasks
        .spawn(claimed, async { [FlagOnDrop::new(&DROPPED)] })
        .unwrap();
    let _ = tasks.run_ready();
    assert!(!DROPPED.load(Relaxed));
    tasks.drop_all();
    assert!(DROPPED.load(Relaxed));
}

#[test]
fn a_task_can_spawn_and_join_a_task() {
    let step = &Cell::new(0);
    let tasks = &Tasks::<3, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let _ = tasks
        .spawn_task(claimed, async move {
            tasks
                .spawn(claimed, async move {
                    tasks
                        .spawn(claimed, async {
                            assert_eq!(step.replace(step.get() + 1), 0);
                        })
                        .unwrap()
                        .await;
                    assert_eq!(step.replace(step.get() + 1), 1);
                })
                .unwrap()
                .await;
            assert_eq!(step.replace(step.get() + 1), 2);
        })
        .unwrap();
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert_eq!(step.get(), 3);
}

#[test]
fn reserve_waits_until_a_task_finishes() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    drop(tasks.spawn(claimed, async {}).unwrap());
    let mut reserve = pin!(tasks.reserve(claimed));
    assert!(reserve.as_mut().poll(&mut cx).is_pending());
    assert!(tasks.slot_waiter.is_set());
    let _ = tasks.run_ready();
    assert!(reserve.as_mut().poll(&mut cx).is_ready());
    assert!(!tasks.slot_waiter.is_set());
}

#[test]
fn a_second_reserve_gets_an_error() {
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let mut cx = Context::from_waker(Waker::noop());
    drop(tasks.spawn(claimed, async {}).unwrap());
    let mut first = pin!(tasks.reserve(claimed));
    let mut second = pin!(tasks.reserve(claimed));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(
        second.as_mut().poll(&mut cx),
        Poll::Ready(Err(SlotWaiterTakenError))
    ));
    assert!(tasks.slot_waiter.is_set());
    let _ = tasks.run_ready();
    assert!(first.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn running_with_nothing_woken_is_idle() {
    let polls = Cell::new(0);
    let tasks = &Tasks::<1, 1024, 0>::new();
    let (scope, _root) = TasksScope::new(tasks);
    let claimed = scope.claimed();
    let _ = tasks.spawn_task(claimed, counting(&polls)).unwrap();
    assert_eq!(tasks.run_ready(), Ran::Progress);
    assert_eq!(tasks.run_ready(), Ran::Idle);
}

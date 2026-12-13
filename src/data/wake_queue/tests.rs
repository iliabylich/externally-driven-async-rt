use core::mem::MaybeUninit;

use super::{WakeQueue, WakeTaskId};
use crate::data::blob::Blob;

const SIZE: usize = WakeQueue::required_size(2);

#[test]
fn waking_pushes_the_slot() {
    let mut bytes = [MaybeUninit::uninit(); SIZE];
    let q = WakeQueue::new(2, &mut Blob::new(&mut bytes)).unwrap();
    let q = &q;
    q.claim();
    let waker = q.waker(WakeTaskId::Task(1));
    waker.wake_by_ref();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(1)));
    assert_eq!(q.pop(), None);
    let clone = waker.clone();
    drop(waker);
    clone.wake();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(1)));
    assert_eq!(q.pop(), None);
}

#[test]
fn duplicate_wakes_queue_the_slot_once() {
    let mut bytes = [MaybeUninit::uninit(); SIZE];
    let q = WakeQueue::new(2, &mut Blob::new(&mut bytes)).unwrap();
    let q = &q;
    q.claim();
    let waker = q.waker(WakeTaskId::Task(0));
    waker.wake_by_ref();
    waker.wake_by_ref();
    waker.wake();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(0)));
    assert_eq!(q.pop(), None);
}

#[test]
fn waking_after_the_queue_was_mutated() {
    let mut bytes = [MaybeUninit::uninit(); SIZE];
    let q = WakeQueue::new(2, &mut Blob::new(&mut bytes)).unwrap();
    let q = &q;
    q.claim();
    let waker = q.waker(WakeTaskId::Task(0));
    q.push(WakeTaskId::Task(1));
    waker.wake_by_ref();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(1)));
    waker.wake();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(0)));
    assert_eq!(q.pop(), None);
}

#[test]
fn dropping_does_not_wake() {
    let mut bytes = [MaybeUninit::uninit(); SIZE];
    let q = WakeQueue::new(2, &mut Blob::new(&mut bytes)).unwrap();
    let q = &q;
    q.claim();
    let waker = q.waker(WakeTaskId::Task(0));
    drop(waker.clone());
    drop(waker);
    assert_eq!(q.pop(), None);
}

#[test]
fn waking_the_root_queues_it_in_order() {
    let mut bytes = [MaybeUninit::uninit(); SIZE];
    let q = WakeQueue::new(2, &mut Blob::new(&mut bytes)).unwrap();
    let q = &q;
    q.claim();
    let root = q.waker(WakeTaskId::Root);
    q.push(WakeTaskId::Task(1));
    root.wake_by_ref();
    q.push(WakeTaskId::Task(0));
    let clone = root.clone();
    drop(root);
    clone.wake();
    assert_eq!(q.pop(), Some(WakeTaskId::Task(1)));
    assert_eq!(q.pop(), Some(WakeTaskId::Root));
    assert_eq!(q.pop(), Some(WakeTaskId::Task(0)));
    assert_eq!(q.pop(), None);
}

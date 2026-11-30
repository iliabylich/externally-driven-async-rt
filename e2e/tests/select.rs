use core::{
    future::{Future, pending, ready},
    pin::pin,
    task::{Context, Poll, Waker},
};

use externally_driven_async_rt::{Either2, Either3, select2, select3};

fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn test_left() {
    assert_eq!(
        poll_once(select2(ready(1), pending::<()>())),
        Poll::Ready(Either2::Left(1))
    );
}

#[test]
fn test_right() {
    assert_eq!(
        poll_once(select2(pending::<()>(), ready(2))),
        Poll::Ready(Either2::Right(2))
    );
}

#[test]
fn test_left_wins_when_both_ready() {
    assert_eq!(
        poll_once(select2(ready(1), ready(2))),
        Poll::Ready(Either2::Left(1))
    );
}

#[test]
fn test_pending() {
    assert_eq!(
        poll_once(select2(pending::<()>(), pending::<()>())),
        Poll::Pending
    );
}

#[test]
fn test3_first() {
    assert_eq!(
        poll_once(select3(ready(1), pending::<()>(), pending::<()>())),
        Poll::Ready(Either3::First(1))
    );
}

#[test]
fn test3_second() {
    assert_eq!(
        poll_once(select3(pending::<()>(), ready(2), pending::<()>())),
        Poll::Ready(Either3::Second(2))
    );
}

#[test]
fn test3_third() {
    assert_eq!(
        poll_once(select3(pending::<()>(), pending::<()>(), ready(3))),
        Poll::Ready(Either3::Third(3))
    );
}

#[test]
fn test3_first_wins_when_all_ready() {
    assert_eq!(
        poll_once(select3(ready(1), ready(2), ready(3))),
        Poll::Ready(Either3::First(1))
    );
}

#[test]
fn test3_pending() {
    assert_eq!(
        poll_once(select3(pending::<()>(), pending::<()>(), pending::<()>())),
        Poll::Pending
    );
}

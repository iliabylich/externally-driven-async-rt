use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project::pin_project;

use crate::{NotEnoughResources, Sleep};

/// A future returned by [`Context::timeout`](crate::Context::timeout).
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct Timeout<'t, F, const N: usize> {
    #[pin]
    future: Option<F>,
    sleep: Option<Sleep<'t, N>>,
}

impl<'t, F, const N: usize> Timeout<'t, F, N> {
    pub(crate) const fn new(future: F, sleep: Sleep<'t, N>) -> Self {
        Self {
            future: Some(future),
            sleep: Some(sleep),
        }
    }
}

impl<F: Future, const N: usize> Future for Timeout<'_, F, N> {
    type Output = Result<MaybeTimedOut<F::Output>, NotEnoughResources>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let Some(future) = this.future.as_mut().as_pin_mut() else {
            unreachable!("a finished timeout can't be polled again");
        };
        let output = match future.poll(cx) {
            Poll::Ready(output) => Ok(MaybeTimedOut::Completed(output)),
            Poll::Pending => {
                let Some(sleep) = this.sleep.as_mut() else {
                    unreachable!("an unfinished timeout always has a sleep");
                };
                match Pin::new(sleep).poll(cx) {
                    Poll::Ready(Ok(())) => Ok(MaybeTimedOut::Timeout),
                    Poll::Ready(Err(err)) => Err(err),
                    Poll::Pending => return Poll::Pending,
                }
            }
        };
        this.future.set(None);
        *this.sleep = None;
        Poll::Ready(output)
    }
}

/// Result of the [`Context::timeout`](crate::Context::timeout)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaybeTimedOut<T> {
    /// Operation has timed out.
    Timeout,
    /// Operation has completed.
    Completed(T),
}

#[cfg(test)]
mod tests {
    use core::{
        future::{Future, pending},
        pin::pin,
        sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        task::{Context, Poll, Waker},
        time::Duration,
    };

    use super::{MaybeTimedOut, Timeout};
    use crate::{
        testing::{FlagOnDrop, fake_instant},
        time::{Instant, Timers},
    };

    #[test]
    fn future_finishing_first_wins() {
        static NOW: AtomicU64 = AtomicU64::new(0);
        fn now() -> Instant {
            fake_instant(&NOW)
        }
        let timers = &Timers::<2>::new(now);
        let mut cx = Context::from_waker(Waker::noop());
        let future = timers.sleep_until(timers.now().saturating_add(Duration::from_millis(10)));
        let sleep = timers.sleep_until(timers.now().saturating_add(Duration::from_secs(60)));
        let mut timeout = pin!(Timeout::new(future, sleep));
        assert_eq!(timeout.as_mut().poll(&mut cx), Poll::Pending);
        NOW.store(10, Relaxed);
        assert_eq!(
            timeout.as_mut().poll(&mut cx),
            Poll::Ready(Ok(MaybeTimedOut::Completed(Ok(()))))
        );
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn elapsing_drops_the_future() {
        static DROPPED: AtomicBool = AtomicBool::new(false);
        static NOW: AtomicU64 = AtomicU64::new(0);
        fn now() -> Instant {
            fake_instant(&NOW)
        }
        let timers = &Timers::<1>::new(now);
        let mut cx = Context::from_waker(Waker::noop());
        let future = async {
            let _flag = FlagOnDrop::new(&DROPPED);
            pending::<()>().await;
        };
        let sleep = timers.sleep_until(timers.now().saturating_add(Duration::from_millis(10)));
        let mut timeout = pin!(Timeout::new(future, sleep));
        assert_eq!(timeout.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!DROPPED.load(Relaxed));
        NOW.store(10, Relaxed);
        assert_eq!(
            timeout.as_mut().poll(&mut cx),
            Poll::Ready(Ok(MaybeTimedOut::Timeout))
        );
        assert!(DROPPED.load(Relaxed));
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn ready_future_beats_a_zero_timeout() {
        let timers = &Timers::<1>::new(Instant::now);
        let mut cx = Context::from_waker(Waker::noop());
        let future = async {
            let value = 1;
            let borrowed = &value;
            core::future::ready(()).await;
            *borrowed
        };
        let mut timeout = pin!(Timeout::new(future, timers.sleep_until(Instant::now())));
        assert_eq!(
            timeout.as_mut().poll(&mut cx),
            Poll::Ready(Ok(MaybeTimedOut::Completed(1)))
        );
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn pending_pinned_future_keeps_its_timer_until_dropped() {
        let timers = &Timers::<1>::new(Instant::now);
        let mut cx = Context::from_waker(Waker::noop());
        {
            let future = async {
                let value = 1;
                let borrowed = &value;
                pending::<()>().await;
                *borrowed
            };
            let sleep = timers.sleep_until(Instant::now().saturating_add(Duration::from_secs(60)));
            let mut timeout = pin!(Timeout::new(future, sleep));
            assert_eq!(timeout.as_mut().poll(&mut cx), Poll::Pending);
            assert_eq!(timeout.as_mut().poll(&mut cx), Poll::Pending);
            assert!(timers.next_deadline().is_some());
        }
        assert_eq!(timers.next_deadline(), None);
    }
}

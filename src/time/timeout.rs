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

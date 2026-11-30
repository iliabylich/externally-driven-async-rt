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
    future: F,
    sleep: Sleep<'t, N>,
}

impl<'t, F, const N: usize> Timeout<'t, F, N> {
    pub(crate) const fn new(future: F, sleep: Sleep<'t, N>) -> Self {
        Self { future, sleep }
    }
}

impl<F: Future, const N: usize> Future for Timeout<'_, F, N> {
    type Output = Result<MaybeTimedOut<F::Output>, NotEnoughResources>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Poll::Ready(output) = this.future.poll(cx) {
            return Poll::Ready(Ok(MaybeTimedOut::Completed(output)));
        }
        match Pin::new(this.sleep).poll(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(MaybeTimedOut::Timeout)),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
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

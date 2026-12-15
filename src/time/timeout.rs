use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
};

use pin_project_lite::pin_project;

use crate::{NotEnoughResources, Sleep};

pin_project! {
    /// A future returned by [`Context::timeout`](crate::Context::timeout).
    #[must_use = "futures do nothing unless polled"]
    pub struct Timeout<'t, F> {
        #[pin]
        future: F,
        sleep: Sleep<'t>,
    }
}

impl<'t, F> Timeout<'t, F> {
    pub(crate) const fn new(future: F, sleep: Sleep<'t>) -> Self {
        Self { future, sleep }
    }
}

impl<F: Future> Future for Timeout<'_, F> {
    type Output = Result<MaybeTimedOut<F::Output>, NotEnoughResources>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Poll::Ready(output) = this.future.poll(cx) {
            return Poll::Ready(Ok(MaybeTimedOut::Completed(output)));
        }
        ready!(Pin::new(this.sleep).poll(cx))?;
        Poll::Ready(Ok(MaybeTimedOut::Timeout))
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

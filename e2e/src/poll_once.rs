use core::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
};

pub async fn poll_once(mut future: Pin<&mut impl Future>) {
    poll_fn(|cx| {
        let _ = future.as_mut().poll(cx);
        Poll::Ready(())
    })
    .await;
}

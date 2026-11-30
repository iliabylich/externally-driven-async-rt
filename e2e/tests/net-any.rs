use core::{pin::pin, task::Poll};
use std::{
    io::{Read, Write},
    os::unix::net,
};

use e2e::{Storage, TempPath, new_local_event_loop, poll_once};
use externally_driven_async_rt::{
    io::{AsyncReadExt, AsyncWrite},
    net::{UnixListener, UnixStream},
};

#[test]
fn an_accepted_stream_reads_data_sent_before_accept() {
    let path = TempPath::new("accept-buffered");
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut listener = UnixListener::bind(&ctx, &addr).unwrap();
        let mut client = net::UnixStream::connect(&path.0).unwrap();
        client.write_all(b"hello").unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 5];
        stream.read_exact(&mut buf).await.unwrap();
        ctx.dispatch(1).unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.events().collect::<Vec<_>>(), [1]);
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(*b"hello"))
    );
}

#[test]
fn a_write_waits_until_the_peer_drains_the_buffer() {
    let path = TempPath::new("stream-full");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        let (_, mut tx) = stream.split();
        while tx.try_write(&[0; 4096]).is_ok() {}
        tx.write(b"x").await.unwrap()
    })
    .unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );

    let (mut peer, _) = listener.accept().unwrap();
    peer.set_nonblocking(true).unwrap();
    while peer.read(&mut [0; 4096]).is_ok() {}
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(1))
    );
}

#[test]
fn both_halves_wait_on_one_stream_at_the_same_time() {
    let path = TempPath::new("stream-both-wait");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        let (mut rx, mut tx) = stream.split();
        while tx.try_write(&[0; 4096]).is_ok() {}
        let mut buf = [0; 5];
        let written = {
            let mut writing = pin!(tx.write(b"x"));
            poll_once(writing.as_mut()).await;
            rx.read_exact(&mut buf).await.unwrap();
            writing.await.unwrap()
        };
        (buf, written)
    })
    .unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );

    let (mut peer, _) = listener.accept().unwrap();
    peer.write_all(b"hello").unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );

    peer.set_nonblocking(true).unwrap();
    while peer.read(&mut [0; 4096]).is_ok() {}
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready((*b"hello", 1)))
    );
}

#[test]
fn a_new_stream_is_unaffected_by_a_dropped_one() {
    let path = TempPath::new("stream-reused");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        drop(UnixStream::connect(&ctx, &addr).await.unwrap());
        let mut stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        let mut buf = [0; 5];
        stream.read_exact(&mut buf).await.unwrap();
        buf
    })
    .unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Pending)
    );

    let _dropped = listener.accept().unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    peer.write_all(b"hello").unwrap();
    assert_eq!(
        event_loop.drain_events_without_blocking(),
        Ok(Poll::Ready(*b"hello"))
    );
}

use core::{pin::pin, task::Poll};
use std::{
    io::{Read, Write},
    os::unix::net,
    sync::mpsc,
    thread,
};

use e2e::{Storage, new_local_event_loop, poll_once};
use externally_driven_async_rt::{
    io::{AsyncReadExt, AsyncWrite},
    net::{NetError, UnixDatagram, UnixListener, UnixStream},
};
use rustix::{
    io::Errno,
    net::{Shutdown, SocketAddrUnix},
};

struct TempPath(String);

impl TempPath {
    fn new(name: &str) -> Self {
        let path = format!("/tmp/edar-{}-{name}", std::process::id());
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn addr(&self) -> rustix::io::Result<SocketAddrUnix> {
        SocketAddrUnix::new(self.0.as_str())
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn path_of(addr: &SocketAddrUnix) -> &[u8] {
    addr.path_bytes().unwrap_or_default()
}

fn std_echo_once(listener: &net::UnixListener) -> std::io::Result<()> {
    let (mut stream, _) = listener.accept()?;
    let mut buf = [0; 5];
    stream.read_exact(&mut buf)?;
    stream.write_all(&buf)
}

#[test]
fn a_stream_exchanges_data_with_a_peer() {
    let path = TempPath::new("stream-echo");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        stream.write(b"hello").await.unwrap();
        let mut buf = [0; 5];
        stream.read_exact(&mut buf).await.unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"hello"));
    peer.join().unwrap().unwrap();
}

#[test]
fn shutting_down_the_write_side_sends_eof() {
    let path = TempPath::new("stream-eof");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let peer = thread::spawn(move || {
        let (mut stream, _) = listener.accept()?;
        stream.read(&mut [0; 1])
    });
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        stream.shutdown(Shutdown::Write)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
    assert_eq!(peer.join().unwrap().unwrap(), 0);
}

#[test]
fn a_stream_reports_its_peer_address() {
    let path = TempPath::new("stream-peer");
    let _listener = net::UnixListener::bind(&path.0).unwrap();
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        path_of(&stream.peer_addr().unwrap()).to_vec()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(path.0.clone().into_bytes()));
}

#[test]
fn connecting_to_a_missing_path_fails() {
    let path = TempPath::new("missing");
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        UnixStream::connect(&ctx, &addr).await.err()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Some(NetError::Os(Errno::NOENT))));
}

#[test]
fn one_half_writes_while_the_other_half_waits_for_data() {
    let path = TempPath::new("stream-halves");
    let listener = net::UnixListener::bind(&path.0).unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = UnixStream::connect(&ctx, &addr).await.unwrap();
        let (mut rx, mut tx) = stream.split();
        let mut buf = [0; 5];
        {
            let mut reading = pin!(rx.read_exact(&mut buf));
            poll_once(reading.as_mut()).await;
            tx.write(b"hello").await.unwrap();
            reading.await.unwrap();
        }
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"hello"));
    peer.join().unwrap().unwrap();
}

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

#[test]
fn a_listener_reports_its_address() {
    let path = TempPath::new("listener-addr");
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let listener = UnixListener::bind(&ctx, &addr).unwrap();
        path_of(&listener.local_addr().unwrap()).to_vec()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(path.0.clone().into_bytes()));
}

#[test]
fn a_listener_accepts_a_client_with_an_unnamed_address() {
    let path = TempPath::new("listener-accept");
    let addr = path.addr().unwrap();
    let client_path = path.0.clone();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut listener = UnixListener::bind(&ctx, &addr).unwrap();
        let client = thread::spawn(move || {
            let mut stream = net::UnixStream::connect(client_path)?;
            stream.write_all(b"ping")?;
            stream.read(&mut [0; 1])
        });
        let (mut stream, peer) = listener.accept().await.unwrap();
        let mut buf = [0; 4];
        stream.read_exact(&mut buf).await.unwrap();
        (client, buf, path_of(&peer).is_empty())
    })
    .unwrap();
    let (client, buf, unnamed) = event_loop.spin().unwrap();
    assert_eq!((buf, unnamed), (*b"ping", true));
    assert_eq!(client.join().unwrap().unwrap(), 0);
}

#[test]
fn accepting_a_client_that_already_disconnected_does_not_fail() {
    let path = TempPath::new("listener-disconnected");
    let addr = path.addr().unwrap();
    let client_path = path.0.clone();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut listener = UnixListener::bind(&ctx, &addr).unwrap();
        let (connected, both_connected) = mpsc::channel();
        let clients = thread::spawn(move || {
            drop(net::UnixStream::connect(&client_path)?);
            let second = net::UnixStream::connect(&client_path)?;
            connected.send(()).unwrap();
            Ok::<_, std::io::Error>(second)
        });
        both_connected.recv().unwrap();
        let accepted = listener.accept().await.map(|_| ());
        (clients, accepted)
    })
    .unwrap();
    let (clients, accepted) = event_loop.spin().unwrap();
    assert_eq!(accepted, Ok(()));
    clients.join().unwrap().unwrap();
}

#[test]
fn a_datagram_socket_reports_its_address() {
    let path = TempPath::new("dgram-addr");
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let socket = UnixDatagram::bind(&ctx, &addr).unwrap();
        path_of(&socket.local_addr().unwrap()).to_vec()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(path.0.clone().into_bytes()));
}

#[test]
fn send_to_and_recv_from_exchange_datagrams_with_a_peer() {
    let ours = TempPath::new("dgram-ours");
    let theirs = TempPath::new("dgram-theirs");
    let peer = net::UnixDatagram::bind(&theirs.0).unwrap();
    let echo = thread::spawn(move || {
        let mut buf = [0; 5];
        let (_, from) = peer.recv_from(&mut buf)?;
        let from = from.as_pathname().ok_or(std::io::ErrorKind::InvalidInput)?;
        peer.send_to(&buf, from)
    });
    let (ours_addr, theirs_addr) = (ours.addr().unwrap(), theirs.addr().unwrap());
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UnixDatagram::bind(&ctx, &ours_addr).unwrap();
        socket.send_to(b"hello", &theirs_addr).await.unwrap();
        let mut buf = [0; 5];
        let (_, from) = socket.recv_from(&mut buf).await.unwrap();
        (buf, path_of(&from).to_vec())
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok((*b"hello", theirs.0.clone().into_bytes()))
    );
    assert_eq!(echo.join().unwrap().unwrap(), 5);
}

#[test]
fn a_connected_datagram_socket_sends_and_receives() {
    let ours = TempPath::new("dgram-connected-ours");
    let theirs = TempPath::new("dgram-connected-theirs");
    let peer = net::UnixDatagram::bind(&theirs.0).unwrap();
    let ours_path = ours.0.clone();
    let echo = thread::spawn(move || {
        let mut buf = [0; 5];
        peer.recv(&mut buf)?;
        peer.send_to(&buf, ours_path)
    });
    let (ours_addr, theirs_addr) = (ours.addr().unwrap(), theirs.addr().unwrap());
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UnixDatagram::bind(&ctx, &ours_addr).unwrap();
        socket.connect(&theirs_addr).unwrap();
        socket.send(b"hello").await.unwrap();
        let mut buf = [0; 5];
        socket.recv(&mut buf).await.unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"hello"));
    assert_eq!(echo.join().unwrap().unwrap(), 5);
}

#[test]
fn an_unbound_datagram_sender_has_an_unnamed_address() {
    let path = TempPath::new("dgram-unbound");
    let addr = path.addr().unwrap();
    let mut storage = Storage::new();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut bound = UnixDatagram::bind(&ctx, &addr).unwrap();
        let mut unbound = UnixDatagram::unbound(&ctx).unwrap();
        unbound.send_to(b"hi", &addr).await.unwrap();
        let mut buf = [0; 2];
        let (_, from) = bound.recv_from(&mut buf).await.unwrap();
        (buf, path_of(&from).is_empty())
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((*b"hi", true)));
}

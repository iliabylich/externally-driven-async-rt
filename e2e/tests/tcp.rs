use core::{
    mem::MaybeUninit,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::pin,
    time::Duration,
};
use std::{
    io::{Read, Write},
    sync::mpsc,
    thread,
};

use e2e::{CONFIG, FDS, RcShared, STORAGE_SIZE, Storage, new_local_event_loop, poll_once};
use externally_driven_async_rt::{
    NotEnoughResources,
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::{NetError, TcpListener, TcpStream},
};
use rustix::{io::Errno, net::Shutdown};

const LOCALHOST: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

fn std_listener() -> std::io::Result<(std::net::TcpListener, SocketAddr)> {
    let listener = std::net::TcpListener::bind(LOCALHOST)?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

fn std_echo_once(listener: &std::net::TcpListener) -> std::io::Result<()> {
    let (mut stream, _) = listener.accept()?;
    let mut buf = [0; 5];
    stream.read_exact(&mut buf)?;
    stream.write_all(&buf)
}

#[test]
fn a_stream_exchanges_data_with_a_peer() {
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = TcpStream::connect(&ctx, addr).await.unwrap();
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
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || {
        let (mut stream, _) = listener.accept()?;
        stream.read(&mut [0; 1])
    });
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = TcpStream::connect(&ctx, addr).await.unwrap();
        stream.shutdown(Shutdown::Write)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
    assert_eq!(peer.join().unwrap().unwrap(), 0);
}

#[test]
fn a_stream_reports_its_addresses() {
    let (_listener, addr) = std_listener().unwrap();
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = TcpStream::connect(&ctx, addr).await.unwrap();
        (
            stream.peer_addr().unwrap(),
            stream.local_addr().unwrap().ip(),
        )
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok((addr, IpAddr::V4(Ipv4Addr::LOCALHOST)))
    );
}

#[test]
fn a_listener_accepts_a_client() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut listener = TcpListener::bind(&ctx, LOCALHOST).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = thread::spawn(move || std::net::TcpStream::connect(addr)?.write_all(b"ping"));
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 4];
        stream.read_exact(&mut buf).await.unwrap();
        client.join().unwrap().unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"ping"));
}

#[test]
fn accepting_a_client_that_already_disconnected_does_not_fail() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut listener = TcpListener::bind(&ctx, LOCALHOST).unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, both_connected) = mpsc::channel();
        let clients = thread::spawn(move || {
            drop(std::net::TcpStream::connect(addr)?);
            let second = std::net::TcpStream::connect(addr)?;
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
fn connecting_to_a_closed_port_fails() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let addr = TcpListener::bind(&ctx, LOCALHOST)
            .unwrap()
            .local_addr()
            .unwrap();
        TcpStream::connect(&ctx, addr).await.err()
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok(Some(NetError::Os(Errno::CONNREFUSED)))
    );
}

#[test]
fn one_half_writes_while_the_other_half_waits_for_data() {
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = TcpStream::connect(&ctx, addr).await.unwrap();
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
fn owned_halves_work_in_different_tasks() {
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = TcpStream::connect(&ctx, addr).await.unwrap();
        let (mut rx, mut tx) = stream.into_split::<RcShared>();
        let writer = ctx
            .spawn(async move |_| tx.write(b"hello").await.unwrap())
            .unwrap();
        let reader = ctx
            .spawn(async move |_| {
                let mut buf = [0; 5];
                rx.read(&mut buf).await.unwrap();
                buf
            })
            .unwrap();
        (writer.await, reader.await)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((5, *b"hello")));
    peer.join().unwrap().unwrap();
}

#[test]
fn an_owned_read_half_reads_after_the_write_half_is_shut_down_and_dropped() {
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || {
        let (mut stream, _) = listener.accept()?;
        let mut received = Vec::new();
        stream.read_to_end(&mut received)?;
        stream.write_all(&received)
    });
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = TcpStream::connect(&ctx, addr).await.unwrap();
        let (mut rx, mut tx) = stream.into_split::<RcShared>();
        tx.write(b"hello").await.unwrap();
        tx.shutdown(Shutdown::Write).unwrap();
        drop(tx);
        let mut buf = [0; 5];
        rx.read_exact(&mut buf).await.unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"hello"));
    peer.join().unwrap().unwrap();
}

#[test]
fn try_read_before_any_data_returns_again() {
    let (_listener, addr) = std_listener().unwrap();
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = TcpStream::connect(&ctx, addr).await.unwrap();
        let (rx, _) = stream.split();
        rx.try_read(&mut [0; 1])
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Err(Errno::AGAIN)));
}

#[test]
fn readiness_then_try_io_exchanges_data() {
    let (listener, addr) = std_listener().unwrap();
    let peer = thread::spawn(move || std_echo_once(&listener));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut stream = TcpStream::connect(&ctx, addr).await.unwrap();
        let (mut rx, mut tx) = stream.split();
        tx.writable().await;
        tx.try_write(b"hello").unwrap();
        let mut buf = [0; 5];
        loop {
            rx.readable().await;
            match rx.try_read(&mut buf) {
                Err(Errno::AGAIN) => {}
                result => break result.map(|_| buf),
            }
        }
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(*b"hello")));
    peer.join().unwrap().unwrap();
}

#[test]
fn a_listener_binds_to_ipv6() {
    let localhost = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0);
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let listener = TcpListener::bind(&ctx, localhost).unwrap();
        listener.local_addr().unwrap().is_ipv6()
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn opening_more_than_fds_sockets_fails_until_one_is_dropped() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let [first, _rest @ ..] =
            core::array::from_fn::<_, FDS, _>(|_| TcpListener::bind(&ctx, LOCALHOST).unwrap());
        let when_full = TcpListener::bind(&ctx, LOCALHOST).err();
        drop(first);
        let after_drop = TcpListener::bind(&ctx, LOCALHOST).err();
        (when_full, after_drop)
    })
    .unwrap();
    let full = NetError::NotEnoughResources(NotEnoughResources::FDs);
    assert_eq!(event_loop.spin(), Ok((Some(full), None)));
}

#[test]
fn keepalive_can_be_set_on_a_connected_stream() {
    let (_listener, addr) = std_listener().unwrap();
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let stream = TcpStream::connect(&ctx, addr).await.unwrap();
        stream.set_keepalive(Duration::from_secs(1), Duration::from_secs(1), 2)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(Ok(())));
}

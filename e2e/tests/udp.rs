use core::{
    mem::MaybeUninit,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use std::thread;

use e2e::{CONFIG, FDS, STORAGE_SIZE, Storage, new_local_event_loop};
use externally_driven_async_rt::{
    NotEnoughResources,
    net::{NetError, UdpSocket},
};
use rustix::io::Errno;

const LOCALHOST: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

fn std_socket() -> std::io::Result<(std::net::UdpSocket, SocketAddr)> {
    let socket = std::net::UdpSocket::bind(LOCALHOST)?;
    socket.set_read_timeout(Some(Duration::from_secs(2)))?;
    let addr = socket.local_addr()?;
    Ok((socket, addr))
}

fn std_echo_once(socket: &std::net::UdpSocket) -> std::io::Result<()> {
    let mut buf = [0; 5];
    let (_, from) = socket.recv_from(&mut buf)?;
    socket.send_to(&buf, from)?;
    Ok(())
}

#[test]
fn a_bound_socket_gets_a_port() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let socket = UdpSocket::bind(&ctx, LOCALHOST).unwrap();
        socket.local_addr().unwrap().port() != 0
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(true));
}

#[test]
fn send_to_and_recv_from_exchange_datagrams_with_a_peer() {
    let (peer, peer_addr) = std_socket().unwrap();
    let echo = thread::spawn(move || std_echo_once(&peer));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UdpSocket::bind(&ctx, LOCALHOST).unwrap();
        socket.send_to(b"hello", peer_addr).await.unwrap();
        let mut buf = [0; 5];
        let (_, from) = socket.recv_from(&mut buf).await.unwrap();
        (buf, from)
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok((*b"hello", peer_addr)));
    echo.join().unwrap().unwrap();
}

#[test]
fn a_connected_socket_sends_and_receives() {
    let (peer, peer_addr) = std_socket().unwrap();
    let echo = thread::spawn(move || std_echo_once(&peer));
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UdpSocket::bind(&ctx, LOCALHOST).unwrap();
        socket.connect(peer_addr).unwrap();
        socket.send(b"hello").await.unwrap();
        let mut buf = [0; 5];
        socket.recv(&mut buf).await.unwrap();
        buf
    })
    .unwrap();
    assert_eq!(event_loop.spin(), Ok(*b"hello"));
    echo.join().unwrap().unwrap();
}

#[test]
fn recv_on_a_socket_connected_to_a_closed_port_fails() {
    let (_, closed) = std_socket().unwrap();
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UdpSocket::bind(&ctx, LOCALHOST).unwrap();
        socket.connect(closed).unwrap();
        socket.send(b"x").await.unwrap();
        socket.recv(&mut [0; 1]).await.err()
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok(Some(NetError::Os(Errno::CONNREFUSED)))
    );
}

#[test]
fn recv_from_on_a_socket_connected_to_a_closed_port_fails() {
    let (_, closed) = std_socket().unwrap();
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let mut socket = UdpSocket::bind(&ctx, LOCALHOST).unwrap();
        socket.connect(closed).unwrap();
        socket.send(b"x").await.unwrap();
        socket.recv_from(&mut [0; 1]).await.err()
    })
    .unwrap();
    assert_eq!(
        event_loop.spin(),
        Ok(Some(NetError::Os(Errno::CONNREFUSED)))
    );
}

#[test]
fn binding_more_than_fds_sockets_fails() {
    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, async |ctx| {
        let _held =
            core::array::from_fn::<_, FDS, _>(|_| UdpSocket::bind(&ctx, LOCALHOST).unwrap());
        UdpSocket::bind(&ctx, LOCALHOST).err()
    })
    .unwrap();
    let full = NetError::NotEnoughResources(NotEnoughResources::FDs);
    assert_eq!(event_loop.spin(), Ok(Some(full)));
}

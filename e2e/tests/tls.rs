use core::{
    mem::MaybeUninit,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, mpsc},
    thread::{self, JoinHandle},
};

use e2e::{CONFIG, STORAGE_SIZE, Storage, new_local_event_loop};
use externally_driven_async_rt::{
    Either2, MaybeTimedOut,
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{NetError, TcpStream},
    select2,
    tls::{INCOMING_LEN, OUTGOING_LEN, PLAINTEXT_LEN, RealtimeClock, TlsError, TlsStream},
};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
    client::UnbufferedClientConnection,
    pki_types::{DnsName, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
};

type ServerStream = StreamOwned<ServerConnection, std::net::TcpStream>;

struct Pki {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
}

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

fn pki() -> TestResult<Pki> {
    pki_with_server_versions(&[&rustls::version::TLS13])
}

fn pki_with_server_versions(
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> TestResult<Pki> {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec![String::from("localhost")])?;
    let cert = cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());

    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(versions)?
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)?;

    let mut roots = RootCertStore::empty();
    roots.add(cert)?;
    let client = ClientConfig::builder_with_details(provider, Arc::new(RealtimeClock))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();

    Ok(Pki {
        client: Arc::new(client),
        server: Arc::new(server),
    })
}

fn serve<T: Send + 'static>(
    config: Arc<ServerConfig>,
    f: impl FnOnce(&mut ServerStream) -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<(SocketAddr, JoinHandle<std::io::Result<T>>)> {
    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
    let addr = listener.local_addr()?;
    let handle = thread::spawn(move || {
        let (sock, _) = listener.accept()?;
        let conn = ServerConnection::new(config).map_err(std::io::Error::other)?;
        let mut stream = StreamOwned::new(conn, sock);
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock)?;
        }
        f(&mut stream)
    });
    Ok((addr, handle))
}

struct Buffers {
    incoming: Vec<u8>,
    outgoing: Vec<u8>,
    plaintext: Vec<u8>,
}

impl Buffers {
    fn new() -> Self {
        Self::with_incoming_len(INCOMING_LEN)
    }

    fn with_incoming_len(len: usize) -> Self {
        Self {
            incoming: vec![0; len],
            outgoing: vec![0; OUTGOING_LEN],
            plaintext: vec![0; PLAINTEXT_LEN],
        }
    }
}

fn localhost() -> ServerName<'static> {
    ServerName::DnsName(DnsName::try_from_str("localhost").unwrap_or_else(|_| unreachable!()))
}

fn payload(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or_default())
        .collect()
}

fn close(stream: &mut ServerStream) -> std::io::Result<()> {
    stream.conn.send_close_notify();
    stream.flush()
}

#[test]
fn a_stream_exchanges_data_and_reads_close_notify_as_eof() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        let version = stream.conn.protocol_version();
        let group = stream
            .conn
            .negotiated_key_exchange_group()
            .map(rustls::crypto::SupportedKxGroup::name);
        let mut buf = [0; 5];
        stream.read_exact(&mut buf)?;
        stream.write_all(&buf)?;
        close(stream)?;
        Ok((version, group))
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            tls.write_all(b"hello").await.unwrap();
            tls.flush().await.unwrap();
            let mut buf = [0; 5];
            tls.read_exact(&mut buf).await.unwrap();
            let eof = tls.read(&mut [0; 1]).await.unwrap();
            (buf, eof)
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((*b"hello", 0)));
    assert_eq!(
        server.join().unwrap().unwrap(),
        (
            Some(rustls::ProtocolVersion::TLSv1_3),
            Some(rustls::NamedGroup::X25519MLKEM768)
        )
    );
}

#[test]
fn tls12_works_too() {
    let pki = pki_with_server_versions(&[&rustls::version::TLS12]).unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        let version = stream.conn.protocol_version();
        let mut buf = [0; 4];
        stream.read_exact(&mut buf)?;
        stream.write_all(&buf)?;
        close(stream)?;
        Ok(version)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            tls.write_all(b"ping").await.unwrap();
            tls.flush().await.unwrap();
            let mut buf = [0; 4];
            tls.read_exact(&mut buf).await.unwrap();
            buf
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok(*b"ping"));
    assert_eq!(
        server.join().unwrap().unwrap(),
        Some(rustls::ProtocolVersion::TLSv1_2)
    );
}

#[test]
fn data_larger_than_a_record_survives_small_reads() {
    const LEN: usize = 100_000;
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        let mut buf = vec![0; LEN];
        stream.read_exact(&mut buf)?;
        stream.write_all(&buf)?;
        close(stream)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            tls.write_all(&payload(LEN)).await.unwrap();
            tls.flush().await.unwrap();
            let mut received = Vec::new();
            let mut buf = [0; 7];
            loop {
                match tls.read(&mut buf).await.unwrap() {
                    0 => break received,
                    len => received.extend_from_slice(&buf[..len]),
                }
            }
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok(payload(LEN)));
    server.join().unwrap().unwrap();
}

#[test]
fn closing_without_close_notify_is_unexpected_eof() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        stream.write_all(b"hi")?;
        stream.flush()?;
        stream.sock.shutdown(std::net::Shutdown::Both)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            let mut buf = [0; 2];
            tls.read_exact(&mut buf).await.unwrap();
            let after = tls.read(&mut [0; 1]).await;
            (buf, matches!(after, Err(TlsError::UnexpectedEof)))
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((*b"hi", true)));
    server.join().unwrap().unwrap();
}

#[test]
fn a_certificate_for_another_name_is_rejected() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |_| Ok(())).unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let name = ServerName::try_from("example.com").unwrap();
            let result: Result<_, TlsError<NetError>> = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, name).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await;
            matches!(result, Err(TlsError::Tls(_)))
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok(true));
    assert!(server.join().unwrap().is_err());
}

#[test]
fn close_sends_close_notify() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        let mut received = Vec::new();
        stream.read_to_end(&mut received)?;
        close(stream)?;
        Ok(received)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            tls.write_all(b"bye").await.unwrap();
            tls.close().await.unwrap();
            assert_eq!(tls.read(&mut [0; 1]).await.unwrap(), 0);
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok(()));
    assert_eq!(server.join().unwrap().unwrap(), b"bye");
}

#[test]
fn a_cancelled_read_loses_nothing() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        thread::sleep(Duration::from_millis(200));
        stream.write_all(b"late")?;
        close(stream)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            let mut timeouts = 0;
            let mut received = Vec::new();
            loop {
                let mut buf = [0; 3];
                let read = ctx.timeout(Duration::from_millis(20), tls.read(&mut buf));
                match read.await.unwrap() {
                    MaybeTimedOut::Timeout => timeouts += 1,
                    MaybeTimedOut::Completed(Ok(0)) => break (timeouts > 0, received),
                    MaybeTimedOut::Completed(Ok(len)) => received.extend_from_slice(&buf[..len]),
                    MaybeTimedOut::Completed(Err(err)) => panic!("{err}"),
                }
            }
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((true, b"late".to_vec())));
    server.join().unwrap().unwrap();
}

#[test]
fn a_handshake_message_larger_than_the_buffer_is_an_error() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |_| Ok(())).unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::with_incoming_len(64);
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let result = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await;
            matches!(result, Err(TlsError::MessageTooLarge))
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok(true));
    assert!(server.join().unwrap().is_err());
}

#[test]
fn unread_data_that_fills_the_plaintext_buffer_blocks_writes_until_read() {
    const LEN: usize = 40_000;
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        stream.write_all(&payload(LEN))?;
        stream.flush()?;
        let mut buf = [0; 4];
        stream.read_exact(&mut buf)?;
        Ok(buf)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            ctx.sleep(Duration::from_millis(200)).await.unwrap();
            let mut received = vec![0; LEN];
            tls.read_exact(&mut received[..1]).await.unwrap();
            let blocked = matches!(tls.write(b"ping").await, Err(TlsError::UnreadData));
            tls.read_exact(&mut received[1..]).await.unwrap();
            tls.write_all(b"ping").await.unwrap();
            tls.flush().await.unwrap();
            (blocked, received == payload(LEN))
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((true, true)));
    assert_eq!(&server.join().unwrap().unwrap(), b"ping");
}

#[test]
fn a_split_stream_reads_while_a_write_is_blocked() {
    const LEN: usize = 16 * 1024 * 1024;
    let pki = pki().unwrap();
    let (greeted, wait_for_greeted) = mpsc::channel();
    let (addr, server) = serve(pki.server, move |stream| {
        thread::sleep(Duration::from_millis(200));
        stream.write_all(b"hello")?;
        stream.flush()?;
        wait_for_greeted
            .recv_timeout(Duration::from_secs(10))
            .map_err(std::io::Error::other)?;
        let mut received = vec![0; LEN];
        stream.read_exact(&mut received)?;
        close(stream)?;
        Ok(received == payload(LEN))
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            let (mut rx, mut tx) = tls.split();
            let data = payload(LEN);
            let mut written = 0;
            let mut greeting = Vec::new();
            let mut buf = [0; 5];
            while greeting.len() < 5 {
                match select2(rx.read(&mut buf), tx.write(&data[written..])).await {
                    Either2::Left(len) => greeting.extend_from_slice(&buf[..len.unwrap()]),
                    Either2::Right(len) => written += len.unwrap(),
                }
            }
            let was_blocked = written < LEN;
            greeted.send(()).unwrap();
            tx.write_all(&data[written..]).await.unwrap();
            tx.flush().await.unwrap();
            let eof = rx.read(&mut buf).await.unwrap();
            (greeting, was_blocked, eof)
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((b"hello".to_vec(), true, 0)));
    assert!(server.join().unwrap().unwrap());
}

#[test]
fn a_split_stream_survives_a_key_update() {
    let pki = pki().unwrap();
    let (addr, server) = serve(pki.server, |stream| {
        stream
            .conn
            .refresh_traffic_keys()
            .map_err(std::io::Error::other)?;
        stream.write_all(b"ping")?;
        stream.flush()?;
        let mut buf = [0; 4];
        stream.read_exact(&mut buf)?;
        close(stream)?;
        Ok(buf)
    })
    .unwrap();

    let mut blob = [MaybeUninit::uninit(); STORAGE_SIZE];
    let mut storage = Storage::new(CONFIG, &mut blob).unwrap();
    let mut event_loop = new_local_event_loop(&mut storage, |ctx| {
        Box::pin(async move {
            let mut buffers = Buffers::new();
            let tcp = TcpStream::connect(&ctx, addr).await.unwrap();
            let mut tls = TlsStream::connect(
                tcp,
                UnbufferedClientConnection::new(pki.client, localhost()).unwrap(),
                &mut buffers.incoming,
                &mut buffers.outgoing,
                &mut buffers.plaintext,
            )
            .await
            .unwrap();
            let (mut rx, mut tx) = tls.split();
            let mut buf = [0; 4];
            rx.read_exact(&mut buf).await.unwrap();
            tx.write_all(b"pong").await.unwrap();
            tx.flush().await.unwrap();
            let eof = rx.read(&mut [0; 1]).await.unwrap();
            (buf, eof)
        })
    })
    .unwrap();

    assert_eq!(event_loop.spin(), Ok((*b"ping", 0)));
    assert_eq!(&server.join().unwrap().unwrap(), b"pong");
}

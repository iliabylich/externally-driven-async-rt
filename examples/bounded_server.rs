#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    clippy::indexing_slicing
)]

use core::{net::SocketAddr, time::Duration};

use externally_driven_async_rt::{
    EventLoopError, MaybeTimedOut, Selector,
    io::{AsyncRead, AsyncWriteExt, WriteAllError},
    net::{NetError, TcpListener},
};

use rustix::{
    event::{PollFd, PollFlags, poll},
    io::Errno,
};

const MAX_CLIENTS: usize = 3;
const MAX_REQUEST_LEN: usize = 64;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

const EVENTS: usize = 256;
const TASKS: usize = MAX_CLIENTS + 1;
const TASK_SIZE: usize = 2048;
const ROOT_TASK_SIZE: usize = 1024;
const TIMERS: usize = MAX_CLIENTS + 2;
const FDS: usize = MAX_CLIENTS + 1;

type EventLoop<'sel> = externally_driven_async_rt::EventLoop<
    'sel,
    Event,
    EVENTS,
    TASKS,
    TASK_SIZE,
    ROOT_TASK_SIZE,
    TIMERS,
    FDS,
>;
type Context<'sel> = externally_driven_async_rt::Context<
    'sel,
    Event,
    EVENTS,
    TASKS,
    TASK_SIZE,
    ROOT_TASK_SIZE,
    TIMERS,
    FDS,
>;
type Storage = externally_driven_async_rt::LoopStorage<
    Event,
    EVENTS,
    TASKS,
    TASK_SIZE,
    ROOT_TASK_SIZE,
    TIMERS,
    FDS,
>;
type TcpStream<'sel> = externally_driven_async_rt::net::TcpStream<'sel, FDS>;

#[derive(Default)]
struct Server {
    active: usize,
    served: usize,
    kicked: usize,
}

#[derive(Debug, Clone, Copy)]
enum Event {
    Listening(SocketAddr),
    Connected(SocketAddr),
    Served {
        peer: SocketAddr,
        len: usize,
    },
    TimedOut(SocketAddr),
    RequestTooLong(SocketAddr),
    Disconnected {
        peer: SocketAddr,
        error: Option<NetError>,
    },
    AcceptFailed(NetError),
    Tick,
}

impl Server {
    fn on_event(&mut self, event: Event) {
        match event {
            Event::Listening(addr) => println!(
                "listening on {addr}, at most {MAX_CLIENTS} clients, \
                 {REQUEST_TIMEOUT:?} per request"
            ),
            Event::Connected(peer) => {
                self.active += 1;
                println!("{peer} connected");
            }
            Event::Served { peer, len } => {
                self.served += 1;
                println!("{peer}: served {len} bytes");
            }
            Event::TimedOut(peer) => {
                self.active -= 1;
                self.kicked += 1;
                println!("{peer} kicked out: no full exchange within {REQUEST_TIMEOUT:?}");
            }
            Event::RequestTooLong(peer) => {
                self.active -= 1;
                self.kicked += 1;
                println!("{peer} kicked out: request longer than {MAX_REQUEST_LEN} bytes");
            }
            Event::Disconnected { peer, error } => {
                self.active -= 1;
                match error {
                    Some(errno) => println!("{peer} disconnected: {errno}"),
                    None => println!("{peer} disconnected"),
                }
            }
            Event::AcceptFailed(errno) => println!("accept failed: {errno}"),
            Event::Tick => println!(
                "{} active, {} requests served, {} clients kicked out",
                self.active, self.served, self.kicked
            ),
        }
    }
}

enum Exchange {
    Served(usize),
    TooLong,
    Closed,
}

async fn accept_loop(ctx: &Context<'_>, addr: SocketAddr) {
    let mut listener = TcpListener::bind(ctx, addr).unwrap();
    ctx.dispatch(Event::Listening(listener.local_addr().unwrap()))
        .unwrap();
    let handle = ctx
        .spawn(async |ctx| {
            loop {
                ctx.sleep(Duration::from_secs(10)).await.unwrap();
                ctx.dispatch(Event::Tick).unwrap();
            }
        })
        .unwrap();
    drop(handle);
    loop {
        let task = ctx.reserve_task().await.unwrap();
        let (stream, peer) = loop {
            match listener.accept().await {
                Ok(client) => break client,
                Err(errno) => {
                    ctx.dispatch(Event::AcceptFailed(errno)).unwrap();
                    ctx.sleep(Duration::from_millis(100)).await.unwrap();
                }
            }
        };
        ctx.dispatch(Event::Connected(peer)).unwrap();
        let ctx = *ctx;
        let handle = task.spawn(async move {
            let event = serve(&ctx, stream, peer).await;
            ctx.dispatch(event).unwrap();
        });
        drop(handle);
    }
}

async fn serve(ctx: &Context<'_>, mut stream: TcpStream<'_>, peer: SocketAddr) -> Event {
    let mut buf = [0; MAX_REQUEST_LEN];
    let mut len = 0;
    loop {
        let exchange = exchange(&mut stream, &mut buf, &mut len);
        match ctx.timeout(REQUEST_TIMEOUT, exchange).await.unwrap() {
            MaybeTimedOut::Completed(Ok(Exchange::Served(len))) => {
                ctx.dispatch(Event::Served { peer, len }).unwrap();
            }
            MaybeTimedOut::Completed(Ok(Exchange::TooLong)) => return Event::RequestTooLong(peer),
            MaybeTimedOut::Completed(Ok(Exchange::Closed)) => {
                return Event::Disconnected { peer, error: None };
            }
            MaybeTimedOut::Completed(Err(errno)) => {
                return Event::Disconnected {
                    peer,
                    error: Some(errno),
                };
            }
            MaybeTimedOut::Timeout => return Event::TimedOut(peer),
        }
    }
}

async fn exchange(
    stream: &mut TcpStream<'_>,
    buf: &mut [u8; MAX_REQUEST_LEN],
    len: &mut usize,
) -> Result<Exchange, NetError> {
    let end = loop {
        if let Some(newline) = buf[..*len].iter().position(|byte| *byte == b'\n') {
            break newline + 1;
        }
        if *len == buf.len() {
            return Ok(Exchange::TooLong);
        }
        let read = stream.read(&mut buf[*len..]).await?;
        if read == 0 {
            return Ok(Exchange::Closed);
        }
        *len += read;
    };
    match stream.write_all(&buf[..end]).await {
        Ok(()) => {}
        Err(WriteAllError::Io(errno)) => return Err(errno),
        Err(WriteAllError::WriteZero) => return Ok(Exchange::Closed),
    }
    buf.copy_within(end..*len, 0);
    *len -= end;
    Ok(Exchange::Served(end))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut storage = Storage::new();
    let addr: SocketAddr = match std::env::args().nth(1) {
        Some(arg) => arg.parse()?,
        None => "127.0.0.1:7879".parse()?,
    };
    let root = async move |ctx: Context<'_>| {
        accept_loop(&ctx, addr).await;
    };
    let mut selector = Selector::new()?;
    let mut server = Server::default();
    // SAFETY: the event loop is never leaked, and no waker outlives `storage`.
    let mut event_loop = unsafe { EventLoop::new(&mut storage, &mut selector, root) }?;
    loop {
        for event in event_loop.events() {
            server.on_event(event);
        }
        match poll(&mut [PollFd::new(&event_loop, PollFlags::IN)], None) {
            Ok(_) | Err(Errno::INTR) => {}
            Err(errno) => return Err(errno.to_string().into()),
        }
        match event_loop.drain_events_without_blocking() {
            Ok(()) => {}
            Err(EventLoopError::RootFinished) => return Ok(()),
            Err(err) => return Err(err.into()),
        }
    }
}

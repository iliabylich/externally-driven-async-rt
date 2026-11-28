#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    clippy::indexing_slicing
)]

use core::{net::SocketAddr, time::Duration};
use std::os::fd::AsFd;

use externally_driven_async_rt::{
    EventLoopError, Selector,
    io::{AsyncRead, AsyncWriteExt, WriteAllError},
    net::{NetError, TcpListener},
};

use rustix::{
    event::{PollFd, PollFlags, poll},
    fd::BorrowedFd,
    io::Errno,
};

const EVENTS: usize = 256;
const TASKS: usize = 5;
const TASK_SIZE: usize = 1024;
const ROOT_TASK_SIZE: usize = 4096;
const TIMERS: usize = 4;
const FDS: usize = 5;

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
    total: usize,
    bytes: u64,
}

#[derive(Debug, Clone, Copy)]
enum Event {
    Listening(SocketAddr),
    Connected(SocketAddr),
    Echoed {
        peer: SocketAddr,
        len: usize,
    },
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
            Event::Listening(addr) => println!("listening on {addr}"),
            Event::Connected(peer) => {
                self.active += 1;
                self.total += 1;
                println!("{peer} connected");
            }
            Event::Echoed { peer, len } => {
                self.bytes += len as u64;
                println!("{peer}: echoed {len} bytes");
            }
            Event::Disconnected { peer, error } => {
                self.active -= 1;
                match error {
                    Some(errno) => println!("{peer} disconnected: {errno}"),
                    None => println!("{peer} disconnected"),
                }
            }
            Event::AcceptFailed(errno) => println!("accept failed: {errno}"),
            Event::Tick => self.print_stats(),
        }
    }

    fn print_stats(&self) {
        println!(
            "{} active, {} total connections, {} bytes echoed",
            self.active, self.total, self.bytes
        );
    }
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
        match listener.accept().await {
            Ok((stream, peer)) => {
                ctx.dispatch(Event::Connected(peer)).unwrap();
                let handle = ctx
                    .spawn(async move |ctx| {
                        let error = echo(&ctx, stream, peer).await.err();
                        ctx.dispatch(Event::Disconnected { peer, error }).unwrap();
                    })
                    .unwrap();
                drop(handle);
            }
            Err(errno) => {
                ctx.dispatch(Event::AcceptFailed(errno)).unwrap();
                ctx.sleep(Duration::from_millis(100)).await.unwrap();
            }
        }
    }
}

async fn echo(
    ctx: &Context<'_>,
    mut stream: TcpStream<'_>,
    peer: SocketAddr,
) -> Result<(), NetError> {
    let mut buf = [0; 512];
    loop {
        let len = stream.read(&mut buf).await?;
        if len == 0 {
            return Ok(());
        }
        match stream.write_all(&buf[..len]).await {
            Ok(()) => {}
            Err(WriteAllError::Io(errno)) => return Err(errno),
            Err(WriteAllError::WriteZero) => return Ok(()),
        }
        ctx.dispatch(Event::Echoed { peer, len }).unwrap();
    }
}

enum Command {
    Stats,
    Quit,
    Unknown(String),
}

fn read_commands(
    stdin: BorrowedFd<'_>,
    pending: &mut Vec<u8>,
    commands: &mut Vec<Command>,
) -> rustix::io::Result<()> {
    let mut buf = [0; 1024];
    let len = rustix::io::read(stdin, &mut buf)?;
    if len == 0 {
        commands.push(Command::Quit);
        return Ok(());
    }
    pending.extend_from_slice(&buf[..len]);
    while let Some(newline) = pending.iter().position(|byte| *byte == b'\n') {
        let line: Vec<u8> = pending.drain(..=newline).collect();
        commands.push(match String::from_utf8_lossy(&line).trim() {
            "stats" => Command::Stats,
            "quit" => Command::Quit,
            other => Command::Unknown(other.to_owned()),
        });
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut storage = Storage::new();
    let addr: SocketAddr = match std::env::args().nth(1) {
        Some(arg) => arg.parse()?,
        None => "127.0.0.1:7878".parse()?,
    };
    let root = async move |ctx: Context<'_>| {
        accept_loop(&ctx, addr).await;
    };
    let mut selector = Selector::new()?;
    let mut server = Server::default();
    // SAFETY: the event loop is never leaked, and no waker outlives `storage`.
    let mut event_loop = unsafe { EventLoop::new(&mut storage, &mut selector, root) }?;
    for event in event_loop.events() {
        server.on_event(event);
    }
    println!("commands: stats, quit");
    let stdin = std::io::stdin();
    let stdin = stdin.as_fd();
    let mut pending = Vec::new();
    let mut commands = Vec::new();

    loop {
        let (loop_ready, stdin_ready) = {
            let mut fds = [
                PollFd::new(&event_loop, PollFlags::IN),
                PollFd::new(&stdin, PollFlags::IN),
            ];
            match poll(&mut fds, None) {
                Ok(_) => {}
                Err(Errno::INTR) => continue,
                Err(errno) => return Err(errno.to_string().into()),
            }
            (!fds[0].revents().is_empty(), !fds[1].revents().is_empty())
        };

        if loop_ready {
            let result = event_loop.drain_events_without_blocking();
            for event in event_loop.events() {
                server.on_event(event);
            }
            match result {
                Ok(()) => {}
                Err(EventLoopError::RootFinished) => return Ok(()),
                Err(err) => return Err(err.into()),
            }
        }

        if stdin_ready {
            match read_commands(stdin, &mut pending, &mut commands) {
                Ok(()) | Err(Errno::INTR) => {}
                Err(errno) => return Err(errno.to_string().into()),
            }
            for command in core::mem::take(&mut commands) {
                match command {
                    Command::Stats => server.print_stats(),
                    Command::Quit => return Ok(()),
                    Command::Unknown(command) => println!("unknown command: {command:?}"),
                }
            }
        }
    }
}

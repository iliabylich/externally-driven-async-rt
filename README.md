## `externally-driven-async-rt`

What is this:

1. an async runtime
2. that is `no_std`
3. and is driven by an external event loop

Why would I need it? Well, the most typical example is building a single shared async library that must be embedded into an external event loop, e.g.

1. `g_source_add_unix_fd` from GIO/GTK
2. `QSocketNotifier` from Qt
3. `MessageQueue.OnFileDescriptorEventListener` on Android
4. `DispatchSource.makeReadSource` on macOS

The whole concept of the library is to define an async closure, wrap it with the runtime provided by this crate, and then pass its file descriptor (because it's epoll/kqueue under the hood) to the outer loop. From there you can subscribe to this epollfd/kqueuefd, and once it's readable you can "poke" the runtime from the outside and make it process accumulated events.

### Where to look

+ [`EventLoop`] - the main type
    + takes an async closure in [`EventLoop::new`], which is `unsafe`: the event loop must not be leaked, and every waker it hands out must be dropped before the storage
    + implements [`rustix::fd::AsFd`]
    + can be driven with [`EventLoop::drain_events_without_blocking`]
    + events dispatched by tasks can be popped between drains with [`EventLoop::events`]
+ [`LoopStorage`] - the storage
    + keeps everything whose count is given by a [`LoopStorageConfig`] (events, tasks, timers, fds) in an uninitialized byte blob that you provide (`[MaybeUninit<u8>]`, so it needs no zeroing), sized with [`LoopStorage::required_size`]; task sizes stay const generics
    + also holds the epoll/kqueue instance, which [`EventLoop::new`] creates
    + borrowed mutably by the [`EventLoop`], so it (and its blob) can live on the stack, in a `Box`, or in a `static` that hands out a `&'static mut` (a `Mutex` or a `static mut` accessed through `&raw mut`)
    + can be used by only one [`EventLoop`] ever: it stays borrowed for the rest of its life, so creating a second one with the same storage doesn't compile, even after the first one is dropped
+ [`Context`] - a shared handle to interact with the event loop
    + provides methods like [`Context::spawn`], [`Context::sleep`]
    + is an argument of most network related operations like [`net::TcpStream::connect`]
+ events - a way to pass data from tasks to the external world
    + define your own event type and pass it to [`LoopStorage`], choose maximum events queue capacity in [`LoopStorageConfig::events`]
    + call [`Context::dispatch`] to push an event into the queue
    + between drains pop what the tasks produced with [`EventLoop::events`]
+ [`net`] module with some types to work with TCP/UDP/Unix sockets
+ `tls` module (behind the `tls` feature, rustls needs a global allocator) with a rustls-based TLS client stream on top of any stream from `net`
    + the crypto provider is up to you: the crate enables no rustls features, so you choose e.g. `aws-lc-rs`
    + `tls::RealtimeClock` is a `TimeProvider` for rustls without `std`

### Example

```rust,no_run
use core::{mem::MaybeUninit, time::Duration};

use externally_driven_async_rt::{LoopStorageConfig, EventLoop, LoopStorage};
use rustix::event::{PollFd, PollFlags, poll};

const TASK_SIZE: usize = 64;
const ROOT_TASK_SIZE: usize = 256;
const CONFIG: LoopStorageConfig = LoopStorageConfig { events: 1, tasks: 1, timers: 1, fds: 1 };

type Event = &'static str;
type Storage<'s> = LoopStorage<'s, Event, TASK_SIZE, ROOT_TASK_SIZE>;
type Loop<'s> = EventLoop<'s, Event, TASK_SIZE, ROOT_TASK_SIZE>;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut blob = [MaybeUninit::uninit(); Storage::required_size(CONFIG)];
    let mut storage = Storage::new(CONFIG, &mut blob)?;
    // SAFETY: the event loop is never leaked, and no waker outlives `storage`.
    let mut event_loop = unsafe {
        Loop::new(&mut storage, async |ctx| loop {
            ctx.sleep(Duration::from_secs(1)).await.unwrap();
            ctx.dispatch("hello").unwrap();
        })
    }?;
    loop {
        poll(&mut [PollFd::new(&event_loop, PollFlags::IN)], None)?;
        let polled = event_loop.drain_events_without_blocking()?;
        for event in event_loop.events() {
            println!("{event}");
        }
        if polled.is_ready() {
            return Ok(());
        }
    }
}
```

As you can see, everything has an upper bound:

1. maximum number of co-existing tasks, not counting the root task (spawning a new one either returns [`NotEnoughResources::Tasks`] or gives you a future depending on whether you use `ctx.spawn()` or `ctx.reserve_task().await` API, only one task can wait for a slot at a time, another one gets [`SlotWaiterTakenError`])
2. maximum size of the future of the task, shared with its output, which keeps the task slot taken until it's joined (exceeding it is a compile-time error)
3. maximum size of the root task (stored separately, it's usually bigger than sub-tasks, exceeding it is a compile-time error)
4. maximum number of co-existing timers (`ctx.sleep(<duration>)` or `ctx.timeout()` API, exceeding it returns an error)
5. maximum number of simultaneously open sockets (a socket holds its slot from creation until it's dropped, creating one more returns an error)
6. maximum number of dispatched events that are not yet popped via `event_loop.events()` (`ctx.dispatch()` returns the event back when the queue is full)

The runtime is single-threaded: waking a waker on any thread other than the one in which the event loop was created panics.

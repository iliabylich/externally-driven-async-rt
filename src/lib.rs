#![no_std]
#![doc = include_str!("../README.md")]
#![warn(
    missing_docs,
    trivial_casts,
    trivial_numeric_casts,
    unused_qualifications,
    deprecated_in_future,
    unused_lifetimes
)]
#![deny(clippy::arithmetic_side_effects)]
#![cfg_attr(test, allow(clippy::arithmetic_side_effects, clippy::as_conversions))]

mod assert_fits;
mod context;
mod data;
mod errors;
mod event_loop;
/// IO traits, implemented by streams from [`net`].
pub mod io;
/// A module that implements TCP/UDP/Unix sockets.
pub mod net;
mod notify;
mod resources;
mod select;
mod selector;
mod storage;
mod strace;
mod tasks;
mod time;
/// TLS client streams on top of rustls.
#[cfg(feature = "tls")]
pub mod tls;

pub use context::Context;
pub use errors::{BlobTooSmallError, EventLoopError, NotEnoughResources, SlotWaiterTakenError};
pub use event_loop::EventLoop;
pub use notify::Notified;
pub use select::{Either2, Either3, select2, select3};
pub use storage::{LoopStorage, LoopStorageConfig};
pub use tasks::{JoinHandle, Reserve, TaskReservation};
pub use time::{MaybeTimedOut, Sleep, Timeout};

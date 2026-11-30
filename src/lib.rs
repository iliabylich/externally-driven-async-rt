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
#![deny(clippy::indexing_slicing, clippy::arithmetic_side_effects)]
#![cfg_attr(test, allow(clippy::arithmetic_side_effects, clippy::as_conversions))]

mod context;
mod conversions;
mod data;
mod errors;
mod event_loop;
/// IO traits, implemented by streams from [`net`].
pub mod io;
/// A module that implements TCP/UDP/Unix sockets.
pub mod net;
mod notify;
mod select;
mod selector;
mod storage;
mod strace;
mod sys;
mod tasks;
#[cfg(test)]
mod testing;
mod time;
mod waker_slot;

pub use context::Context;
pub use errors::{EventLoopError, NotEnoughResources, SlotWaiterTakenError};
pub use event_loop::EventLoop;
pub use notify::Notified;
pub use select::{Either2, Either3, select2, select3};
pub use storage::LoopStorage;
pub use tasks::{JoinHandle, Reserve, TaskReservation};
pub use time::{MaybeTimedOut, Sleep, Timeout};

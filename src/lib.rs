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
mod event_loop;
#[cfg(test)]
mod integration;
/// IO traits, implemented by streams from [`net`].
pub mod io;
/// A module that implements TCP/UDP/Unix sockets.
pub mod net;
mod not_enough_resources;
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
pub use event_loop::{EventLoop, EventLoopError};
pub use not_enough_resources::NotEnoughResources;
pub use notify::Notified;
pub use select::{Either2, Either3, select2, select3};
pub use storage::LoopStorage;
pub use tasks::{JoinHandle, Reserve, SlotWaiterTakenError, TaskReservation};
pub use time::{MaybeTimedOut, Sleep, Timeout};

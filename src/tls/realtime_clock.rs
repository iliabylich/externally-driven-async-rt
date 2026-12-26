use core::time::Duration;

use rustix::time::{ClockId, clock_gettime};
use rustls::{pki_types::UnixTime, time_provider::TimeProvider};

/// A [`TimeProvider`] that reads the wall clock with `clock_gettime(CLOCK_REALTIME)`.
///
/// rustls needs one to check certificate validity periods when it's built without `std`, pass it
/// to [`ClientConfig::builder_with_details`](rustls::ClientConfig::builder_with_details).
#[derive(Debug, Clone, Copy, Default)]
pub struct RealtimeClock;

impl TimeProvider for RealtimeClock {
    fn current_time(&self) -> Option<UnixTime> {
        let time = clock_gettime(ClockId::Realtime);
        let secs = u64::try_from(time.tv_sec).ok()?;
        let nanos = u32::try_from(time.tv_nsec).ok()?;
        Some(UnixTime::since_unix_epoch(Duration::new(secs, nanos)))
    }
}

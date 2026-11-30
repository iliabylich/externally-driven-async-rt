use core::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};

use crate::time::Instant;

pub(crate) fn fake_instant(millis: &AtomicU64) -> Instant {
    Instant(0).saturating_add(Duration::from_millis(millis.load(Relaxed)))
}

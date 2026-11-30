use crate::{selector::TimerChange, time::Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[must_use]
pub(crate) enum KernelTimer {
    #[default]
    Disarmed,
    Armed(Instant),
}

impl KernelTimer {
    pub(crate) fn flush(
        self,
        deadline: Option<Instant>,
        now: Instant,
    ) -> (Self, Option<TimerChange>) {
        match (self, deadline) {
            (Self::Armed(armed), Some(deadline)) if armed == deadline => (self, None),
            (_, Some(deadline)) => (
                Self::Armed(deadline),
                Some(TimerChange::Arm(deadline.saturating_sub(now))),
            ),
            (Self::Armed(_), None) => (Self::Disarmed, Some(TimerChange::Disarm)),
            (Self::Disarmed, None) => (self, None),
        }
    }
}

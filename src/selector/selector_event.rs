use crate::selector::Directions;

pub(crate) const EVENTS_PER_CALL: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum SelectorEvent {
    Io { idx: usize, ready: Directions },
    Timer,
    Notify,
}

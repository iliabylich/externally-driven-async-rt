#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum Direction {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[must_use]
pub(crate) enum Directions {
    #[default]
    Empty,
    Read,
    Write,
    Both,
}

impl Directions {
    pub(crate) const fn with(self, direction: Direction) -> Self {
        match (self, direction) {
            (Self::Empty | Self::Read, Direction::Read) => Self::Read,
            (Self::Empty | Self::Write, Direction::Write) => Self::Write,
            _ => Self::Both,
        }
    }

    pub(crate) const fn without(self, direction: Direction) -> Self {
        match (self, direction) {
            (Self::Both, Direction::Read) => Self::Write,
            (Self::Both, Direction::Write) => Self::Read,
            (Self::Read, Direction::Read) | (Self::Write, Direction::Write) => Self::Empty,
            (directions, _) => directions,
        }
    }

    pub(crate) const fn contains(self, direction: Direction) -> bool {
        matches!(
            (self, direction),
            (Self::Both, _) | (Self::Read, Direction::Read) | (Self::Write, Direction::Write)
        )
    }
}

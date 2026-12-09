use crate::bitfield::{
    bitfield,
    or_closed,
};

/// What has happened to the request that cannot unhappen. One event, recorded at most once
/// and never erased, so the field only ever gains bits and recording it is a `fetch_or`. Every
/// combination is a history, so the field is closed under OR. Finishing is not here: it is the
/// [reader word](crate::readers::AtomicReaders)'s bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum History {
    /// Nothing has happened yet.
    Empty = 0b0,
    /// The caller gave up: nobody wants the response.
    Cancelled = 0b1,
}

bitfield!(History { Empty, Cancelled });

impl History {
    #[inline(always)]
    pub const fn cancelled(self) -> bool {
        self.discriminant() & History::Cancelled.discriminant() != 0
    }
}

// Recording is OR: the field is closed under it, which is what lets a record be one `fetch_or`.
or_closed!(History);

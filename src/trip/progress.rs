use crate::lane::{
    lane,
    records,
};

/// ## Progress
///
/// What has happened to the trip that cannot unhappen: it departed, which is to say took a
/// slot, and it is over. Each recorded at most once and never erased, so the lane only ever
/// gains bits and recording one is a `fetch_or`. Every combination is a progress, so the lane
/// is closed under OR.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Progress {
    /// Neither yet: forming, or waiting for a slot.
    Pending = 0b00,
    /// Took a slot; the trip is under way.
    Underway = 0b01,
    /// Over without ever taking a slot.
    Abandoned = 0b10,
    /// Took a slot, and the trip is over.
    Done = 0b11,
}

lane!(Progress {
    Pending,
    Underway,
    Abandoned,
    Done
});

impl Progress {
    #[inline(always)]
    pub const fn departed(self) -> bool {
        self.discriminant() & Progress::Underway.discriminant() != 0
    }

    #[inline(always)]
    pub const fn over(self) -> bool {
        self.discriminant() & Progress::Abandoned.discriminant() != 0
    }
}

// Recording is OR: the lane is closed under it, which is what lets a record be one `fetch_or`.
records!(Progress);

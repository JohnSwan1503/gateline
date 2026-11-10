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

impl Progress {
    pub const ALL: [Progress; 4] = [
        Progress::Pending,
        Progress::Underway,
        Progress::Abandoned,
        Progress::Done,
    ];

    #[inline(always)]
    pub const fn departed(self) -> bool {
        self.discriminant() & Progress::Underway.discriminant() != 0
    }

    #[inline(always)]
    pub const fn over(self) -> bool {
        self.discriminant() & Progress::Abandoned.discriminant() != 0
    }

    /// This progress with everything in `event` recorded too. Recording twice is recording
    /// once.
    #[inline(always)]
    pub const fn record(self, event: Progress) -> Progress {
        match (
            self.departed() || event.departed(),
            self.over() || event.over(),
        ) {
            (false, false) => Progress::Pending,
            (true, false) => Progress::Underway,
            (false, true) => Progress::Abandoned,
            (true, true) => Progress::Done,
        }
    }

    /// Position in [`Progress::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Progress> {
        match bits {
            0b00 => Some(Progress::Pending),
            0b01 => Some(Progress::Underway),
            0b10 => Some(Progress::Abandoned),
            0b11 => Some(Progress::Done),
            _ => None,
        }
    }
}

/// Recording is OR: the lane is closed under it, which is what lets a record be one `fetch_or`.
const _: () = {
    let mut i = 0;
    while i < Progress::ALL.len() {
        let mut j = 0;
        while j < Progress::ALL.len() {
            let (a, b) = (Progress::ALL[i], Progress::ALL[j]);
            let Some(both) = Progress::try_from_discriminant(a.discriminant() | b.discriminant())
            else {
                panic!("the progress lane must be closed under OR")
            };
            assert!(
                both.discriminant() == a.record(b).discriminant(),
                "recording must be OR"
            );
            j += 1;
        }
        i += 1;
    }
};

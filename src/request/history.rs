/// ## History
///
/// What has happened to the request that cannot unhappen. One event, recorded at most once
/// and never erased, so the lane only ever gains bits and recording it is a `fetch_or`. Every
/// combination is a history, so the lane is closed under OR. Finishing is not here: it is the
/// [reader word](crate::readers)'s bit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum History {
    /// Nothing has happened yet.
    Empty = 0b0,
    /// The caller gave up: nobody wants the answer.
    Cancelled = 0b1,
}

impl History {
    pub const ALL: [History; 2] = [History::Empty, History::Cancelled];

    #[inline(always)]
    pub const fn cancelled(self) -> bool {
        self.discriminant() & History::Cancelled.discriminant() != 0
    }

    /// This history with everything in `event` recorded too. Recording twice is recording
    /// once.
    #[inline(always)]
    pub const fn record(self, event: History) -> History {
        match self.cancelled() || event.cancelled() {
            false => History::Empty,
            true => History::Cancelled,
        }
    }

    /// Position in [`History::ALL`]: 0 or 1, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<History> {
        match bits {
            0b0 => Some(History::Empty),
            0b1 => Some(History::Cancelled),
            _ => None,
        }
    }
}

/// Recording is OR: the lane is closed under it, which is what lets a record be one `fetch_or`.
const _: () = {
    let mut i = 0;
    while i < History::ALL.len() {
        let mut j = 0;
        while j < History::ALL.len() {
            let (a, b) = (History::ALL[i], History::ALL[j]);
            let Some(both) = History::try_from_discriminant(a.discriminant() | b.discriminant())
            else {
                panic!("the history lane must be closed under OR")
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

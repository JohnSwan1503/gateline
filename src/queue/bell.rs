use crate::sync::{
    AtomicU8,
    Ordering,
};

/// ## Bell
///
/// How producers wake the one scheduler without a lock and without a lost wakeup. Two bits:
/// parked, set by the scheduler just before it sleeps, and rung, set by a producer just after
/// it pushes. Every combination is a state, so the lane is closed under OR, and within one
/// pass each bit goes on once, so recording either is a `fetch_or`. Like
/// [`History`](crate::request::History), the enum is the state and [`AtomicBell`] moves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Bell {
    /// The scheduler is awake, and nothing has rung since it last looked.
    Quiet = 0b00,
    /// The scheduler is asleep, or about to be, and nothing has rung since it last looked.
    Parked = 0b01,
    /// A producer rang since the scheduler last looked. It is awake and will see.
    Rung = 0b10,
    /// A producer rang a parked scheduler: a wake is on its way.
    Woken = 0b11,
}

impl Bell {
    pub const ALL: [Bell; 4] = [Bell::Quiet, Bell::Parked, Bell::Rung, Bell::Woken];

    #[inline(always)]
    pub const fn parked(self) -> bool {
        self.discriminant() & Bell::Parked.discriminant() != 0
    }

    #[inline(always)]
    pub const fn rung(self) -> bool {
        self.discriminant() & Bell::Rung.discriminant() != 0
    }

    /// This state with everything in `event` recorded too.
    #[inline(always)]
    pub const fn record(self, event: Bell) -> Bell {
        Bell::from_bits(self.discriminant() | event.discriminant())
    }

    /// The state in the low two bits of `bits`. Every two-bit value is one.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> Bell {
        match bits & 0b11 {
            0b00 => Bell::Quiet,
            0b01 => Bell::Parked,
            0b10 => Bell::Rung,
            _ => Bell::Woken,
        }
    }

    /// Position in [`Bell::ALL`]: 0 to 3, for tables.
    #[inline(always)]
    pub const fn index(self) -> usize {
        self.discriminant() as usize
    }

    #[inline(always)]
    pub const fn discriminant(self) -> u8 {
        self as u8
    }

    #[inline(always)]
    pub const fn try_from_discriminant(bits: u8) -> Option<Bell> {
        if bits <= 0b11 {
            Some(Bell::from_bits(bits))
        } else {
            None
        }
    }
}

/// Recording is OR: the lane is closed under it, which is what lets a record be one `fetch_or`.
const _: () = {
    let mut i = 0;
    while i < Bell::ALL.len() {
        let mut j = 0;
        while j < Bell::ALL.len() {
            let (a, b) = (Bell::ALL[i], Bell::ALL[j]);
            assert!(
                a.record(b).discriminant() == a.discriminant() | b.discriminant(),
                "recording must be OR"
            );
            j += 1;
        }
        assert!(
            Bell::from_bits(Bell::ALL[i].discriminant()).discriminant()
                == Bell::ALL[i].discriminant(),
            "from_bits is the identity"
        );
        i += 1;
    }
};

/// ## Atomic Bell
///
/// The scheduler's pass is [`looking`], which makes the bell quiet, then drain every ring,
/// then [`park`], which sleeps only if nothing rang since the look. A producer pushes, then
/// [`ring`]s. The producer whose ring finds the bell parked and not yet rung is the one that
/// wakes the scheduler; every other producer in that idle period sees it rung already and does
/// nothing. The actual sleep and wake are the caller's: `thread::park` and `unpark`, or
/// whatever the runtime offers.
///
/// [`looking`]: AtomicBell::looking
/// [`park`]: AtomicBell::park
/// [`ring`]: AtomicBell::ring
#[cfg_attr(feature = "internals", doc = "```")]
#[cfg_attr(not(feature = "internals"), doc = "```ignore")]
/// use gateline::internals::{
///     AtomicBell,
///     Bell,
/// };
///
/// let bell = AtomicBell::new();
///
/// // A producer pushes and rings while the scheduler is busy elsewhere.
/// assert!(
///     !bell.ring(),
///     "not asleep: it will see the push on its next look"
/// );
/// assert_eq!(bell.load(), Bell::Rung);
///
/// // The scheduler looks, finds nothing more to do, and sleeps.
/// bell.looking();
/// assert!(bell.park(), "nothing rang since it looked");
/// assert_eq!(bell.load(), Bell::Parked);
/// assert!(bell.ring(), "the first producer after that wakes it");
/// assert!(!bell.ring(), "the second does not");
/// assert_eq!(bell.load(), Bell::Woken);
///
/// // Awake, it looks again, and a producer rings between that look and its park.
/// bell.looking();
/// assert!(!bell.ring());
/// assert!(!bell.park(), "so it must look again instead of sleeping");
/// assert_eq!(bell.load(), Bell::Quiet);
/// ```
pub struct AtomicBell(AtomicU8);

impl AtomicBell {
    #[cfg(not(loom))]
    pub const fn new() -> AtomicBell {
        AtomicBell(AtomicU8::new(Bell::Quiet.discriminant()))
    }

    #[cfg(loom)]
    pub fn new() -> AtomicBell {
        AtomicBell(AtomicU8::new(Bell::Quiet.discriminant()))
    }

    pub fn load(&self) -> Bell {
        Bell::from_bits(self.0.load(Ordering::Acquire))
    }

    /// A producer rings after pushing. One `fetch_or`. `true` means the scheduler was parked
    /// and nobody had rung since: the caller wakes it.
    #[inline]
    pub fn ring(&self) -> bool {
        let prior = Bell::from_bits(self.0.fetch_or(Bell::Rung.discriminant(), Ordering::AcqRel));
        prior == Bell::Parked
    }

    /// The scheduler, having drained everything since its last look, is about to sleep. One
    /// `fetch_or`. `true` means it may; `false` means a producer rang since the look, the bell
    /// is quiet again, and the scheduler should look again.
    #[inline]
    pub fn park(&self) -> bool {
        let prior = Bell::from_bits(
            self.0
                .fetch_or(Bell::Parked.discriminant(), Ordering::AcqRel),
        );
        if prior.rung() {
            self.looking();
            false
        } else {
            true
        }
    }

    /// The scheduler is awake and about to look at the rings: whatever rang before now, it
    /// will see. One `swap`. Returns the state as it was.
    #[inline]
    pub fn looking(&self) -> Bell {
        Bell::from_bits(self.0.swap(Bell::Quiet.discriminant(), Ordering::AcqRel))
    }

    pub fn is_parked(&self) -> bool {
        self.load().parked()
    }

    pub fn is_rung(&self) -> bool {
        self.load().rung()
    }
}

impl Default for AtomicBell {
    fn default() -> AtomicBell {
        AtomicBell::new()
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::{
            Arc,
            atomic::AtomicUsize,
        },
        thread,
    };

    use super::*;

    /// Two producers push and ring while the scheduler looks once and parks. If it parked
    /// having missed a push, some ring must have found it parked.
    #[test]
    fn loom_no_wakeup_is_lost() {
        loom::model(|| {
            let bell = Arc::new(AtomicBell::new());
            let pushed = Arc::new(AtomicUsize::new(0));
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let (bell, pushed) = (Arc::clone(&bell), Arc::clone(&pushed));
                    thread::spawn(move || {
                        pushed.fetch_add(1, Ordering::Release);
                        bell.ring()
                    })
                })
                .collect();
            bell.looking();
            let seen = pushed.load(Ordering::Acquire);
            let parked = bell.park();
            let wakes = producers
                .into_iter()
                .map(|producer| usize::from(producer.join().unwrap()))
                .sum::<usize>();
            assert!(
                !parked || seen == 2 || wakes >= 1,
                "parked {parked} having seen {seen} pushes, and {wakes} wakes"
            );
            assert!(wakes <= 1, "one wake per idle period");
        });
    }
}

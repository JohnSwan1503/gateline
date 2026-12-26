use crate::{
    bitfield::{
        bitfield,
        or_closed,
    },
    sync::{
        AtomicU8,
        Ordering,
    },
};

/// How producers wake the one scheduler without a lock and without a lost wakeup. Two bits:
/// parked, set by the scheduler just before it sleeps, and notified, set by a producer just after
/// it pushes. Every combination is a state, so the field is closed under OR, and within one
/// tick each bit goes on once, so recording either is a `fetch_or`. Like
/// [`History`](crate::request::History), the enum is the state and [`AtomicParkState`] moves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ParkState {
    /// The scheduler is awake, and nothing has notified it since it last looked.
    Idle = 0b00,
    /// The scheduler is asleep, or about to be, and nothing has notified it since it last looked.
    Parked = 0b01,
    /// A producer notified the scheduler since it last looked. It is awake and will see.
    Notified = 0b10,
    /// A producer notified a parked scheduler: a wake is on its way.
    Woken = 0b11,
}

bitfield!(ParkState {
    Idle,
    Parked,
    Notified,
    Woken
});

impl ParkState {
    #[cfg(any(test, feature = "internals"))]
    #[inline(always)]
    pub const fn parked(self) -> bool {
        self.discriminant() & ParkState::Parked.discriminant() != 0
    }

    #[inline(always)]
    pub const fn notified(self) -> bool {
        self.discriminant() & ParkState::Notified.discriminant() != 0
    }

    /// The state in the low two bits of `bits`. Every two-bit value is one.
    #[inline(always)]
    pub const fn from_bits(bits: u8) -> ParkState {
        match bits & 0b11 {
            0b00 => ParkState::Idle,
            0b01 => ParkState::Parked,
            0b10 => ParkState::Notified,
            _ => ParkState::Woken,
        }
    }
}

// Recording is OR: the field is closed under it, which is what lets a record be one `fetch_or`.
or_closed!(ParkState);

const _: () = {
    let mut i = 0;
    while i < ParkState::ALL.len() {
        assert!(
            ParkState::from_bits(ParkState::ALL[i].discriminant()).discriminant()
                == ParkState::ALL[i].discriminant(),
            "from_bits is the identity"
        );
        i += 1;
    }
};

/// The scheduler's tick is [`begin_tick`], which makes the park state idle, then drain every ring,
/// then [`park`], which sleeps only if nothing notified it since the look. A producer pushes, then
/// calls [`notify`]. The producer whose notification finds the scheduler parked and not yet
/// notified is the one that wakes the scheduler; every other producer in that idle period sees it
/// notified already and does nothing. The actual sleep and wake are the caller's: `thread::park`
/// and `unpark`, or whatever the runtime offers.
///
/// [`begin_tick`]: AtomicParkState::begin_tick
/// [`park`]: AtomicParkState::park
/// [`notify`]: AtomicParkState::notify
#[cfg_attr(feature = "internals", doc = "```")]
#[cfg_attr(not(feature = "internals"), doc = "```ignore")]
/// use gateline::internals::{
///     AtomicParkState,
///     ParkState,
/// };
///
/// let park_state = AtomicParkState::new();
///
/// // A producer pushes and notifies while the scheduler is busy elsewhere.
/// assert!(
///     !park_state.notify(),
///     "not asleep: it will see the push on its next look"
/// );
/// assert_eq!(park_state.load(), ParkState::Notified);
///
/// // The scheduler looks, finds nothing more to do, and sleeps.
/// park_state.begin_tick();
/// assert!(park_state.park(), "nothing notified it since it looked");
/// assert_eq!(park_state.load(), ParkState::Parked);
/// assert!(park_state.notify(), "the first producer after that wakes it");
/// assert!(!park_state.notify(), "the second does not");
/// assert_eq!(park_state.load(), ParkState::Woken);
///
/// // Awake, it looks again, and a producer notifies between that look and its park.
/// park_state.begin_tick();
/// assert!(!park_state.notify());
/// assert!(!park_state.park(), "so it must look again instead of sleeping");
/// assert_eq!(park_state.load(), ParkState::Idle);
/// ```
pub struct AtomicParkState(AtomicU8);

/// Above the state's two bits: the scheduler has gone, and the pool is closed; see
/// [`AtomicParkState::close`]. Set once, and never cleared.
const CLOSED: u8 = 0b100;

impl AtomicParkState {
    pub fn new() -> AtomicParkState {
        AtomicParkState(AtomicU8::new(ParkState::Idle.discriminant()))
    }

    pub fn load(&self) -> ParkState {
        ParkState::from_bits(self.0.load(Ordering::Acquire))
    }

    /// A producer notifies after pushing. One `fetch_or`. `true` means the scheduler was parked
    /// and nobody had notified it since: the caller wakes it.
    #[inline]
    pub fn notify(&self) -> bool {
        self.notify_closed().is_some()
    }

    /// [`notify`](AtomicParkState::notify), saying too whose wake it is. `None` if nobody is
    /// to be woken. `Some(false)` if the scheduler was parked: the caller wakes it. And
    /// `Some(true)` if the scheduler has gone, and nobody ticks in its place at this moment:
    /// the caller does ([`close`](AtomicParkState::close)). The same one `fetch_or`, and one
    /// test more of the word it returned, by a caller that has somebody to wake.
    #[inline]
    pub(crate) fn notify_closed(&self) -> Option<bool> {
        let prior = self
            .0
            .fetch_or(ParkState::Notified.discriminant(), Ordering::AcqRel);
        (ParkState::from_bits(prior) == ParkState::Parked).then_some(prior & CLOSED != 0)
    }

    /// The scheduler goes, and leaves the pool closed: one swap, to a state that is awake,
    /// with nothing notified, and closed for good. From here the state is moved by
    /// [`begin_closed`](AtomicParkState::begin_closed) and
    /// [`park_closed`](AtomicParkState::park_closed) alone, which keep it closed, and by
    /// whoever notifies.
    ///
    /// A closed pool has no scheduler to wake. Whoever notifies and finds the state parked
    /// ticks in the scheduler's place, as [`notify_closed`](AtomicParkState::notify_closed)
    /// tells it to, and parks the state again when it is done: so one caller ticks at a
    /// time, and a notification that comes while it does brings it round again.
    #[inline]
    pub(crate) fn close(&self) {
        self.0.swap(CLOSED, Ordering::AcqRel);
    }

    /// [`begin_tick`](AtomicParkState::begin_tick), for a tick made in the place of a
    /// scheduler that has gone.
    #[inline]
    pub(crate) fn begin_closed(&self) {
        self.0.swap(CLOSED, Ordering::AcqRel);
    }

    /// [`park`](AtomicParkState::park), after a tick made in the place of a scheduler that
    /// has gone: `false` means a producer notified since the tick looked, and whoever ticked
    /// ticks again.
    #[inline]
    pub(crate) fn park_closed(&self) -> bool {
        let prior = self
            .0
            .fetch_or(ParkState::Parked.discriminant(), Ordering::AcqRel);
        !ParkState::from_bits(prior).notified()
    }

    /// Has the scheduler gone? One load.
    #[cfg(test)]
    pub(crate) fn is_closed(&self) -> bool {
        self.0.load(Ordering::Acquire) & CLOSED != 0
    }

    /// The scheduler, having drained everything since its last look, is about to sleep. One
    /// `fetch_or`. `true` means it may; `false` means a producer notified it since the look, the
    /// park state is idle again, and the scheduler should look again.
    #[inline]
    pub fn park(&self) -> bool {
        let prior = ParkState::from_bits(
            self.0
                .fetch_or(ParkState::Parked.discriminant(), Ordering::AcqRel),
        );
        if prior.notified() {
            self.begin_tick();
            false
        } else {
            true
        }
    }

    /// The scheduler is awake and about to look at the rings: whatever it was notified of before
    /// now, it will see. One `swap`. Returns the state as it was.
    #[inline]
    pub fn begin_tick(&self) -> ParkState {
        ParkState::from_bits(
            self.0
                .swap(ParkState::Idle.discriminant(), Ordering::AcqRel),
        )
    }

    #[cfg(any(test, feature = "internals"))]
    pub fn is_parked(&self) -> bool {
        self.load().parked()
    }

    /// Is the scheduler asleep, or about to be, with no notification since it last looked? One
    /// load and no write. Then no tick is under way, and every push that notified it before this
    /// was there for a tick that is over: the rings hold only what is being pushed now, or
    /// what stands behind a push not yet finished.
    ///
    /// Never of a pool whose scheduler has gone ([`close`](AtomicParkState::close)): nobody
    /// waits unseen beside that.
    #[inline]
    pub fn is_asleep(&self) -> bool {
        self.0.load(Ordering::Acquire) == ParkState::Parked.discriminant()
    }

    pub fn is_notified(&self) -> bool {
        self.load().notified()
    }
}

impl Default for AtomicParkState {
    fn default() -> AtomicParkState {
        AtomicParkState::new()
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

    /// Two producers push and notify while the scheduler looks once and parks. If it parked
    /// having missed a push, some notification must have found it parked.
    #[test]
    fn loom_no_wakeup_is_lost() {
        loom::model(|| {
            let park_state = Arc::new(AtomicParkState::new());
            let pushed = Arc::new(AtomicUsize::new(0));
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let (park_state, pushed) = (Arc::clone(&park_state), Arc::clone(&pushed));
                    thread::spawn(move || {
                        pushed.fetch_add(1, Ordering::Release);
                        park_state.notify()
                    })
                })
                .collect();
            park_state.begin_tick();
            let seen = pushed.load(Ordering::Acquire);
            let parked = park_state.park();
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

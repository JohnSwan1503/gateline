//! The floor: holding work back, shedding it, and letting it in again.

use super::{
    Pool,
    shared::CLOSED,
};
use crate::{
    profile::Priority,
    status::PoolStatus,
};

impl<Req, Res> Pool<Req, Res> {
    /// Hold work back: admit nothing less urgent than `floor` from now on. One `fetch_or`; it
    /// never lowers the floor. Returns the pool as it was.
    ///
    /// Work below the floor is not rejected for it. Background and interactive groups wait for the
    /// floor to come down, and the groups behind them at their priority wait with them;
    /// best-effort work is rejected, as it is whenever it finds no room. Critical work is
    /// never below the floor, and what already holds a slot keeps it.
    ///
    /// Unless the policy says a raised floor rejects
    /// ([`Policy::reject_below_floor`](crate::Policy::reject_below_floor)): then this is
    /// [`shed_below`](Pool::shed_below).
    pub fn raise_floor(&self, floor: Priority) -> PoolStatus {
        if self.shared.published.reject_below_floor() {
            return self.shed_below(floor);
        }
        self.shared.status.raise_floor(floor)
    }

    /// Shed load: reject everything less urgent than `floor` from now on, until
    /// [`lower_floor`](Pool::lower_floor) lets it back in. It raises the floor, as
    /// [`raise_floor`](Pool::raise_floor) does, and never lowers it. Returns the pool as it
    /// was.
    ///
    /// Where a raised floor makes the work below it wait, this turns it away, so that an
    /// overloaded service answers "not now" at once and spends nothing on what it will not
    /// do. Work below the floor that arrives from here on is rejected where it arrives:
    /// [`Outcome::Rejected`], [`Entered::Rejected`](crate::Entered::Rejected) or
    /// [`Error::Rejected`], with no request claimed for it and nothing sent to the scheduler.
    /// Work below the floor that already waits is rejected by the scheduler, which this
    /// notifies: queued groups, a batch that lingers, an exclusive job that has not begun its
    /// drain, a caller waiting to lead its key. What already holds a slot keeps it, and
    /// critical work is never below the floor.
    ///
    /// Two writes, of two words, and a notification; and work is shed only where both words
    /// say so. A floor raised here while another caller lowers it is left as one of them
    /// would have it, or raised and not shedding: work below it then waits, as under
    /// `raise_floor`, until the floor is raised or lowered again.
    ///
    /// [`Error::Rejected`]: crate::Error::Rejected
    /// [`Outcome::Rejected`]: crate::Outcome::Rejected
    pub fn shed_below(&self, floor: Priority) -> PoolStatus {
        self.shared
            .shed_floor
            .fetch_or(floor.discriminant(), core::sync::atomic::Ordering::Release);
        let prior = self.shared.status.raise_floor(floor);
        self.shared.notify();
        prior
    }

    /// Let work back in: admit everything at least as urgent as `floor` from now on, and
    /// shed nothing that urgent. One `fetch_and` on each of the two floors, which never
    /// raises either, and one notification, so the scheduler sends what waited. Returns the
    /// pool as it was.
    pub fn lower_floor(&self, floor: Priority) -> PoolStatus {
        // The floor first, and then the byte that says what is below it is rejected, where
        // `shed_below` writes the byte first: so the byte is never left up over a floor that
        // came down, to turn the next floor raised into one that sheds.
        let prior = self.shared.status.lower_floor(floor);
        self.shared.shed_floor.fetch_and(
            floor.discriminant() | CLOSED,
            core::sync::atomic::Ordering::Release,
        );
        self.shared.notify();
        prior
    }
}

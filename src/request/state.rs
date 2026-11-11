/// Where a request is in its life; see [`Ticket::state`](crate::Ticket::state). Not stored:
/// read off two words, whether the request is on a trip and whether the scheduler has finished
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    /// In the queue. The scheduler may seat it or refuse it.
    Waiting,
    /// On a trip, which has not been retired: waiting for a slot, or running.
    Seated,
    /// Turned away before any trip.
    Refused,
    /// The trip ran and is over. Whether it was answered is the [`Outcome`](crate::Outcome)'s
    /// to say.
    Done,
}

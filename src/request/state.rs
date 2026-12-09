/// Where a request is in its life; see [`Ticket::state`](crate::Ticket::state). Not stored:
/// read off two words, whether the request is in a group and whether the scheduler has finished
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    /// In the queue. The scheduler may attach it or reject it.
    Queued,
    /// In a group, which has not been retired: waiting for a slot, or running.
    Scheduled,
    /// Rejected before any group.
    Rejected,
    /// The group is over. Whether it got a response is the [`Outcome`](crate::Outcome)'s to say.
    Done,
}

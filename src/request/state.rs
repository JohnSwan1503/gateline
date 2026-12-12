/// Lifecycle state of a submitted request, returned by [`Ticket::state`](crate::Ticket::state).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    /// Submitted and waiting for the scheduler to attach or reject it.
    Queued,
    /// Attached to an active group (waiting for a slot or currently running).
    Scheduled,
    /// Terminal: rejected before entering a group.
    Rejected,
    /// Terminal: the group finished; poll the [`Ticket`](crate::Ticket) for the
    /// [`Outcome`](crate::Outcome).
    Done,
}

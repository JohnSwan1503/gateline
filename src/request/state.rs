/// ## State
///
/// Where a request is in its life. Not stored: read off the request word's role and the
/// reader word's finished bit by [`Node::state`](crate::node::Node::state).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    /// In the queue. The scheduler may seat it or refuse it.
    Waiting,
    /// On a trip. The leader will finish it.
    Seated,
    /// Turned away before any trip.
    Refused,
    /// The trip is over.
    Done,
}

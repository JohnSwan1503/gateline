//! Work comes in: an entry its callers run themselves, a submission for a runner, and a follower of
//! another's request.

use std::sync::Arc;

use super::{
    Pool,
    shared::RequestMeta,
    ticket::Ticket,
};
use crate::{
    acquire,
    enter::Enter,
    node::Submission,
    profile::Sharing,
    scheduler::Dispatch,
};

impl<Req, Res> Pool<Req, Res> {
    /// Submit work the callers run themselves, with no runner between. Await what this returns for
    /// the caller's [`Entered`](crate::Entered); if the pool has no room for another request in
    /// flight that is [`Entered::Full`](crate::Entered::Full), the first time it is polled, and the
    /// payload is dropped here. The request is attached as any other is, by its key: the first
    /// caller for a key leads the group, and its [`Enter`] resolves to an
    /// [`Entered::Leader`](crate::Entered::Leader), holding the slot. It runs the work for everyone
    /// who joined, puts their responses, and finishes. The rest resolve to their responses, read in
    /// place, as a [`Ticket`] does.
    ///
    /// A request entered and one submitted may share a group. Whoever leads it runs it: the
    /// caller, if the leader was entered, and the dispatch closure's runner if it was
    /// submitted, in which case an entered member resolves to its response like any other.
    ///
    /// Under a driver, the first caller for a key takes its slot itself, as an
    /// [acquire](Pool::acquire) does, and leads at once, with no tick and no wake. A caller that
    /// comes for the key while that work is in flight, within the policy's
    /// [coalesce window](crate::Policy::coalesce_window), joins it there, and the leader responds
    /// to it and wakes it as it finishes, again with no tick; so such a leader finds itself alone
    /// among its [`members`](crate::Leader::members). With no room, a leader waits for its slot as
    /// any request does, and whoever comes for its key meanwhile joins it. Work that batches always
    /// waits for the scheduler, which is the one that gathers a batch; so does work that caps what
    /// it shares a group with, and keyed work under a policy with a coalesce window of zero.
    ///
    /// A leader that goes away before finishing loses the group, and the policy's
    /// [`on_leader_lost`](crate::Policy::on_leader_lost) says whether the next entered member leads
    /// it or it ends with no response.
    ///
    /// ```
    /// use std::{
    ///     task::{
    ///         Context,
    ///         Poll,
    ///         Waker,
    ///     },
    ///     time::Instant,
    /// };
    ///
    /// use gateline::{
    ///     Entered,
    ///     Policy,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<&str, usize>::new(1, 8, Policy::for_slots(1));
    /// let mut cx = Context::from_waker(Waker::noop());
    ///
    /// // Two callers want the same row. The first leads; the second follows.
    /// let read = || Submission::new(Profile::read(), "row 7").with_key(7);
    /// let mut first = pool.enter(read());
    /// let mut second = pool.enter(read());
    /// scheduler.tick(Instant::now(), &mut |_| {
    ///     unreachable!("nothing is dispatched")
    /// });
    ///
    /// let Poll::Ready(Entered::Leader(leader)) = first.poll(&mut cx) else {
    ///     panic!("the first caller leads")
    /// };
    /// assert!(second.poll(&mut cx).is_pending());
    ///
    /// // The leader does the work once, under the slot, in its own task.
    /// assert_eq!(leader.members().count(), 2);
    /// let row = leader.payload().expect("what it asked for, lent");
    /// leader.respond(row.len()).unwrap();
    /// leader.finish();
    ///
    /// // The follower reads the leader's response in place.
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let Poll::Ready(Entered::Done(response)) = second.poll(&mut cx) else {
    ///     panic!("responded to")
    /// };
    /// assert_eq!(*response, 5);
    /// ```
    pub fn enter(&self, submission: Submission<Req>) -> Enter<'_, Req, Res> {
        let shared = &*self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Enter::new(Ticket::rejected(self, submission.profile));
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Enter::new(Ticket::full(self, submission.profile));
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        let priority = submission.profile.priority();
        node.reset_as(&submission, 0, true);
        // SAFETY: the claimer of an index is its payload cell's one giver.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that coalesces by its key takes its place in the key's flight: it leads it, or
        // joins the one in the air, and the scheduler hears of it only if it must wait for a
        // slot; see `enter_flight`. Work that shares nothing leads at once with room and nothing
        // waiting at its priority or above; see `dispatch_direct`.
        let (profile, key, weight) = (submission.profile, submission.key, submission.weight);
        let settled = if acquire::shares(profile, key) {
            acquire::enter_flight(shared, index, profile, key, weight)
        } else {
            // The scheduler is notified for what an undone take owes by the push below, which
            // always notifies.
            acquire::dispatch_direct(shared, index, profile, weight, false)
                .map(drop)
                .map_err(drop)
        };
        if settled.is_err() {
            shared.push(index, priority);
        }
        Enter::new(Ticket::live(self, index))
    }

    /// Submit a request. One slab claim, a few stores, one handoff, one push, at most one
    /// notification. No clock: background work's starvation timeout and a batch's linger count from
    /// the tick that attaches the request, which reads the time only for those.
    ///
    /// Await the [`Ticket`] for the request's [`Outcome`]. If the pool has no room for
    /// another request in flight, the payload is dropped here, the ticket holds no request,
    /// and it resolves to [`Outcome::Full`] the first time it is polled. A caller that means
    /// to submit again keeps a clone of what it submits. The same goes for work the pool is
    /// shedding ([`shed_below`](Pool::shed_below)), which resolves to [`Outcome::Rejected`]:
    /// one load of a byte says so, before anything is claimed.
    ///
    /// With no room for it while the scheduler sleeps, a request the scheduler would only hold
    /// until a slot comes back notifies nobody: it marks its rank in the pool status, as the
    /// scheduler marks the rank of a group it leaves waiting, and whoever gives back a slot that
    /// rank may take notifies the scheduler, as for any group the scheduler holds. That is
    /// interactive and critical work that shares nothing, or batches with no linger, under a
    /// driver, with the exclusive state open; anything else notifies the scheduler, and so does any
    /// request when the scheduler's last tick left room.
    ///
    /// And while the scheduler lets a batch linger to grow, a request it would only attach to that
    /// batch takes a place in the batch's key's word, by one compare-and-swap, and notifies nobody:
    /// the tick that sends the batch off, when its linger is up, attaches it first. The last place
    /// notifies the scheduler, since a full batch goes at once. That is a batch whose weight is not
    /// capped, under a driver, for work the policy takes and that is not exclusive.
    ///
    /// Under a driver whose dispatch a caller may call, the tokio driver's `spawn_combining`,
    /// a submission that shares nothing is dispatched here and now if there is room and nothing
    /// waits at its priority or above: the caller takes the slot, as an [acquire](Pool::acquire)
    /// does, and calls the dispatch itself, with no push, no tick and no wake, whoever else
    /// is calling it. Its [`Dispatch`] names no group, and its runner's
    /// [`complete`](Pool::complete) gives the slot back and finishes the request there and
    /// then.
    ///
    /// The index's cells are empty: whoever released it dropped a payload no runner took or
    /// a response no caller took. So the payload goes in with a load and two stores.
    ///
    /// [`Outcome`]: crate::Outcome
    /// [`Outcome::Full`]: crate::Outcome::Full
    /// [`Outcome::Rejected`]: crate::Outcome::Rejected
    pub fn submit(&self, submission: Submission<Req>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        if shared.is_shed(submission.profile.priority()) {
            return Ticket::rejected(self, submission.profile);
        }
        let Some(index) = shared.claim_request(submission.profile.priority()) else {
            return Ticket::full(self, submission.profile);
        };
        let record = shared.requests.record(index);
        let node = &record.node;
        node.reset(&submission, 0);
        debug_assert!(
            !record.response.is_full(),
            "a released index leaves its cells empty"
        );
        // SAFETY: the claimer of an index is its payload cell's one giver: only `submit` and
        // `enter` put into a payload cell, each for the index it claimed, which nobody else
        // holds.
        let put = unsafe { record.payload.put_owned(submission.payload) };
        debug_assert!(put.is_ok(), "empty, and nobody else has the index");
        // Work that shares nothing, with room and nothing waiting at its priority or above,
        // is dispatched here and now, if the driver lets its dispatch run on this thread; see
        // `dispatch_direct`.
        let profile = submission.profile;
        let mut owed = false;
        if (submission.key == 0 || profile.sharing() == Sharing::Unshared)
            && let Some(dispatch) = shared.direct.get()
        {
            match acquire::dispatch_direct(shared, index, profile, submission.weight, true) {
                Ok(slot) => {
                    dispatch(Dispatch {
                        group: 0,
                        slot,
                        leader: index,
                        last: index,
                        exclusive: false,
                        bypass: false,
                    });
                    return Ticket::live(self, index);
                }
                Err(owes) => owed = owes,
            }
        }
        shared.push_submitted(
            index,
            &RequestMeta {
                profile,
                key: submission.key,
                max_batch_size: submission.max_batch_size,
                max_batch_weight: submission.max_batch_weight,
            },
            owed,
        );
        Ticket::live(self, index)
    }

    /// Another ticket for the response `of` will get: a follower of it, with no payload and no
    /// weight of its own. One slab claim, one reader added, a few stores, one push, one
    /// notification.
    ///
    /// The follower carries `of`'s profile, so it queues at `of`'s priority. The scheduler attaches
    /// it to `of`'s group if that still stands, to be finished with it, and finishes it at once if
    /// `of` already is; either way it resolves to the response `of` reads, or to no response if the
    /// runner gave none. A follower of a follower reads the response that one reads, even if that
    /// one was dropped meanwhile.
    ///
    /// It is rejected if `of` is, or if the policy will not take it, and for nothing else. A
    /// follower the scheduler comes to before `of`, because it was promoted past it, say, has `of`
    /// attached first.
    ///
    /// If the pool has no room for another request in flight, or had none for `of`, which
    /// then has no response to come, the follower resolves to [`Outcome::Full`].
    ///
    /// ## Panics
    ///
    /// Panics if `of` came from another pool, or if the response it reads has 2^30 readers
    /// already.
    ///
    /// [`Outcome::Full`]: crate::Outcome::Full
    pub fn follow(&self, of: &Ticket<'_, Req, Res>) -> Ticket<'_, Req, Res> {
        let shared = &self.shared;
        assert!(
            Arc::ptr_eq(shared, &of.pool.shared),
            "a ticket from another pool"
        );
        if of.index() == 0 {
            // The pool had no room for `of`, or was shedding it, and `of` has no response to
            // come: nor has this, for the same reason.
            return if of.is_rejected() {
                Ticket::rejected(self, of.profile())
            } else {
                Ticket::full(self, of.profile())
            };
        }
        let requests = &shared.requests;
        let of_node = requests.get(of.index());
        let word = of_node.word().load();
        // `of` holds a claim on the cell it reads until `of` is released, so that cell cannot be
        // released under this add. But the scheduler moves an explicit follower's claim when it
        // decides it: as it attaches it, before the attach, which this load acquires, or as it
        // rejects it, which leaves it off a group for good. So a leader is read only of an `of` on
        // a group, and an `of` off one is the target itself, which the scheduler resolves when it
        // attaches the follower. A keyed `of` gets its claim and its leader just after it is
        // attached, and the scheduler adds that claim before it finishes the leader, so an add that
        // finds that leader lands before the finish or after the claim, and the leader is not
        // released under it either way.
        let target = match of_node.leader() {
            leader if leader != 0 && word.role().in_group() => leader,
            _ => of.index(),
        };
        requests.get(target).readers().add();
        let Some(index) = shared.claim_request(word.profile().priority()) else {
            // Not the last out: `of` still reads it.
            requests.get(target).readers().leave();
            return Ticket::full(self, word.profile());
        };
        let profile = word.profile();
        let node = requests.get(index);
        node.reset(&Submission::new(profile, ()).with_weight(0), target);
        debug_assert!(
            !requests.payload(index).is_full() && !requests.response(index).is_full(),
            "a released index leaves its cells empty"
        );
        shared.push(index, profile.priority());
        Ticket::live(self, index)
    }
}

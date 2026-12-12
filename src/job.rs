//! RAII wrapper ([`Job`]) for runner-dispatched work; see [`Pool::job`].

use core::fmt;

use crate::{
    pool::Pool,
    scheduler::Dispatch,
};

impl<Req, Res> Pool<Req, Res> {
    /// Wraps a [`Dispatch`] in an RAII [`Job`] guard that automatically calls
    /// [`Pool::complete`] when dropped (including on early returns or panics).
    ///
    /// Call this once per [`Dispatch`] handed to a runner's dispatch callback (see
    /// [`Builder::spawn_with`](crate::Builder::spawn_with)).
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
    ///     Outcome,
    ///     Pool,
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let (pool, mut scheduler) = Pool::<u64, String>::builder(8).build();
    /// let mut ticket = pool.submit(Submission::new(Profile::read(), 42));
    /// let mut dispatches = Vec::new();
    /// scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
    ///
    /// // Process the dispatch; dropping `job` completes the group and releases the slot.
    /// let job = pool.job(dispatches[0]);
    /// for member in job.members() {
    ///     if let Some(user_id) = member.payload() {
    ///         let _ = member.respond(format!("user-{user_id}"));
    ///     }
    /// }
    /// drop(job);
    ///
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let mut cx = Context::from_waker(Waker::noop());
    /// let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
    ///     panic!("expected response")
    /// };
    /// assert_eq!(*response, "user-42");
    /// ```
    pub fn job(&self, dispatch: Dispatch) -> Job<'_, Req, Res> {
        Job {
            pool: self,
            dispatch,
        }
    }
}

/// RAII guard for a runner-dispatched group, created by [`Pool::job`].
///
/// Provides access to the admitted slot and each request via [`Job::members`]. Dropping the
/// `Job` calls [`Pool::complete`] so every member wakes with its stored response (or
/// [`Outcome::NoResponse`](crate::Outcome::NoResponse)) and the slot returns to the pool even on
/// early returns or panic unwinding.
#[must_use = "dropping a job ends it at once: whoever it has not responded to reads no response"]
pub struct Job<'a, Req, Res> {
    pool: &'a Pool<Req, Res>,
    dispatch: Dispatch,
}

impl<Req, Res> Job<'_, Req, Res> {
    /// Returns the 1-based slot index (`1..=slots`) held by this job until drop.
    pub fn slot(&self) -> u16 {
        self.dispatch.slot
    }

    /// Returns the underlying [`Dispatch`] metadata.
    pub fn dispatch(&self) -> &Dispatch {
        &self.dispatch
    }

    /// Iterates over each [`JobMember`] in this dispatch in join order.
    ///
    /// For coalesced groups, only the first member's stored response is read by followers; for
    /// batches, each member receives its own response.
    pub fn members(&self) -> impl Iterator<Item = JobMember<'_, Req, Res>> + '_ {
        let pool = self.pool;
        pool.members(&self.dispatch)
            .map(move |index| JobMember { pool, index })
    }
}

impl<Req, Res> Drop for Job<'_, Req, Res> {
    fn drop(&mut self) {
        self.pool.complete(&self.dispatch);
    }
}

impl<Req, Res> fmt::Debug for Job<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Job")
            .field("dispatch", &self.dispatch)
            .finish()
    }
}

/// A single request inside a runner [`Job`], yielded by [`Job::members`].
///
/// Borrows the `Job` so payloads and response cells cannot be accessed after completion.
pub struct JobMember<'j, Req, Res> {
    pool: &'j Pool<Req, Res>,
    index: u16,
}

impl<Req, Res> JobMember<'_, Req, Res> {
    /// Returns this member's 1-based request index.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// Takes the payload submitted with this request.
    ///
    /// Returns `None` if the payload was already taken or if this member is a follower with no
    /// payload.
    pub fn payload(&self) -> Option<Req> {
        self.pool.payload(self.index)
    }

    /// Stores `response` for this request.
    ///
    /// Returns `Err(response)` if a response has already been written.
    pub fn respond(&self, response: Res) -> Result<(), Res> {
        self.pool.respond(self.index, response)
    }
}

impl<Req, Res> fmt::Debug for JobMember<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobMember")
            .field("index", &self.index)
            .finish()
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        panic::{
            AssertUnwindSafe,
            catch_unwind,
        },
        task::{
            Context,
            Poll,
            Waker,
        },
        time::Instant,
    };

    use super::*;
    use crate::{
        Outcome,
        Policy,
        Scheduler,
        Submission,
        profile::Profile,
    };

    type Req = &'static str;
    type Res = usize;

    /// One tick, and the dispatches it sent.
    fn tick(scheduler: &mut Scheduler<Req, Res>) -> Vec<Dispatch> {
        let mut dispatches = Vec::new();
        scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
        dispatches
    }

    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[test]
    fn a_job_responds_to_its_member_and_gives_the_slot_back_as_it_drops() {
        let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 8, Policy::for_slots(1));
        let mut ticket = pool.submit(Submission::new(Profile::write(), "hello"));
        let dispatches = tick(&mut scheduler);
        let job = pool.job(dispatches[0]);
        assert_eq!(job.slot(), 1);
        assert_eq!(job.dispatch(), &dispatches[0]);
        let members: Vec<_> = job.members().collect();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].index(), ticket.index());
        let text = members[0].payload().expect("what it asked for");
        assert_eq!(members[0].payload(), None, "taken once");
        assert_eq!(members[0].respond(text.len()), Ok(()));
        assert_eq!(members[0].respond(0), Err(0), "responded to once");
        assert_eq!(pool.status().busy(), 1, "held while the job lives");
        assert!(ticket.poll(&mut cx()).is_pending());
        drop(members);
        drop(job);
        assert_eq!(pool.status().busy(), 0, "the slot is back");
        tick(&mut scheduler);
        let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx()) else {
            panic!("responded to")
        };
        assert_eq!(*response, 5);
    }

    #[test]
    fn a_job_has_every_member_of_a_batch_and_a_response_for_each() {
        const BATCHED: Profile = Profile::read_batched();
        let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 8, Policy::for_slots(1));
        // The slot is held, so the three gather into one batch while they wait.
        let mut held = pool.submit(Submission::new(Profile::write(), "held"));
        let first = tick(&mut scheduler);
        let mut tickets: Vec<_> = ["a", "bb", "ccc"]
            .into_iter()
            .map(|text| pool.submit(Submission::new(BATCHED, text).with_key(7)))
            .collect();
        assert!(tick(&mut scheduler).is_empty());
        drop(pool.job(first[0]));
        assert_eq!(held.poll(&mut cx()), Poll::Ready(Outcome::NoResponse));
        let dispatches = tick(&mut scheduler);
        assert_eq!(dispatches.len(), 1, "one batch");
        let job = pool.job(dispatches[0]);
        let asked: Vec<_> = job
            .members()
            .filter_map(|member| Some((member.payload()?, member)))
            .collect();
        assert_eq!(asked.len(), 3);
        for (text, member) in &asked {
            // The last is left with no response.
            if text.len() < 3 {
                member.respond(text.len()).unwrap();
            }
        }
        drop(asked);
        drop(job);
        tick(&mut scheduler);
        let outcomes: Vec<_> = tickets
            .iter_mut()
            .map(|ticket| match ticket.poll(&mut cx()) {
                Poll::Ready(Outcome::Done(response)) => Some(*response),
                Poll::Ready(Outcome::NoResponse) => None,
                other => panic!("finished: {other:?}"),
            })
            .collect();
        assert_eq!(outcomes, [Some(1), Some(2), None]);
    }

    #[test]
    fn a_runner_that_panics_holds_no_slot_and_leaves_nobody_waiting() {
        let (pool, mut scheduler) = Pool::<Req, Res>::new(1, 8, Policy::for_slots(1));
        let mut ticket = pool.submit(Submission::new(Profile::write(), "hello"));
        let dispatches = tick(&mut scheduler);
        let ran = catch_unwind(AssertUnwindSafe(|| {
            let job = pool.job(dispatches[0]);
            let member = job.members().next().expect("the one member");
            let _text = member.payload();
            panic!("the work failed");
        }));
        assert!(ran.is_err());
        assert_eq!(pool.status().busy(), 0, "the slot came back as it unwound");
        tick(&mut scheduler);
        assert_eq!(ticket.poll(&mut cx()), Poll::Ready(Outcome::NoResponse));
        // And the pool goes on.
        let mut next = pool.submit(Submission::new(Profile::write(), "next"));
        let dispatches = tick(&mut scheduler);
        let job = pool.job(dispatches[0]);
        for member in job.members() {
            member.respond(1).unwrap();
        }
        drop(job);
        tick(&mut scheduler);
        assert!(matches!(
            next.poll(&mut cx()),
            Poll::Ready(Outcome::Done(response)) if *response == 1
        ));
    }
}

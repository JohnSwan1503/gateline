//! A runner's hold on the work it was handed; see [`Pool::job`].

use core::fmt;

use crate::{
    pool::Pool,
    scheduler::Dispatch,
};

impl<Req, Res> Pool<Req, Res> {
    /// The work `dispatch` names, for the runner that performs it: what each of its requests
    /// asked for, somewhere to put each one's response, and the slot, which goes back when the
    /// [`Job`] is dropped. Once for each dispatch the dispatch closure is handed.
    ///
    /// It stands for [`members`](Pool::members), [`payload`](Pool::payload),
    /// [`respond`](Pool::respond) and [`complete`](Pool::complete) called in turn with the
    /// same dispatch, and ends the work however the runner leaves it, a panic included.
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
    /// // The scheduler is ticked by hand here, and hands the one dispatch to this thread.
    /// let (pool, mut scheduler) = Pool::<String, usize>::builder(8).unstarted();
    /// let mut ticket = pool.submit(Submission::new(Profile::write(), "hello".to_string()));
    /// let mut dispatches = Vec::new();
    /// scheduler.tick(Instant::now(), &mut |dispatch| dispatches.push(dispatch));
    ///
    /// // The runner: what each request asked for, and a response for each.
    /// let job = pool.job(dispatches[0]);
    /// for member in job.members() {
    ///     if let Some(text) = member.payload() {
    ///         let _ = member.respond(text.len());
    ///     }
    /// }
    /// // Everyone who joined is told, and the slot goes back.
    /// drop(job);
    ///
    /// scheduler.tick(Instant::now(), &mut |_| unreachable!());
    /// let mut cx = Context::from_waker(Waker::noop());
    /// let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
    ///     panic!("responded to")
    /// };
    /// assert_eq!(*response, 5);
    /// ```
    ///
    /// Under a driver the dispatch closure is handed each dispatch, and passes it to
    /// whatever makes the job of it; [`Builder::spawn_tokio_with`](crate::Builder) has that.
    pub fn job(&self, dispatch: Dispatch) -> Job<'_, Req, Res> {
        Job {
            pool: self,
            dispatch,
        }
    }
}

/// Work a runner was handed, and holds a slot for: one request, or several that share the
/// slot as a batch. From [`Pool::job`].
///
/// The runner reads what each [member](Job::members) asked for, does the work, and responds to
/// them. Dropping the job ends it: every member reads its response, or
/// [`Outcome::NoResponse`](crate::Outcome::NoResponse) if it was given none, and the slot
/// goes back to the pool. That happens however the runner leaves, so work that panics or
/// returns early holds no slot and leaves nobody waiting.
///
/// It borrows the pool, as a [`Ticket`](crate::Ticket) does. A task that owns a handle to the
/// pool can hold a job across its awaits.
#[must_use = "dropping a job ends it at once: whoever it has not responded to reads no response"]
pub struct Job<'a, Req, Res> {
    pool: &'a Pool<Req, Res>,
    dispatch: Dispatch,
}

impl<Req, Res> Job<'_, Req, Res> {
    /// The slot held, `1..=slots`: which connection or worker, say, the work goes through.
    /// Nothing else holds it until the job is dropped.
    pub fn slot(&self) -> u16 {
        self.dispatch.slot
    }

    /// The dispatch this job was made from, as the dispatch closure was handed it.
    pub fn dispatch(&self) -> &Dispatch {
        &self.dispatch
    }

    /// The job's requests, in the order they joined. One, for work that shares nothing; each
    /// request of a batch; and for identical requests that coalesce, each of them,
    /// though only the first's response is read: the rest read that one.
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

/// One request of a [`Job`], as its runner sees it: what it asked for, and where its response
/// goes. It borrows the job, so nothing of the work is touched once the job has ended.
pub struct JobMember<'j, Req, Res> {
    pool: &'j Pool<Req, Res>,
    index: u16,
}

impl<Req, Res> JobMember<'_, Req, Res> {
    /// The request's index, as [`Ticket::index`](crate::Ticket::index) names it.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// What the request asked for, taken out to work on: `None` the second time, and for a
    /// [follower](Pool::follow), which carries nothing.
    pub fn payload(&self) -> Option<Req> {
        self.pool.payload(self.index)
    }

    /// The response for this request. One a request: `Err` hands a second one back.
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

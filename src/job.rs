//! A runner's hold on the work it was handed; see [`Pool::job`].

use core::fmt;

use crate::{
    pool::Pool,
    scheduler::Departure,
};

impl<P, A> Pool<P, A> {
    /// The work `departure` names, for the runner that performs it: what each request aboard
    /// asked for, somewhere to put each one's answer, and the slot, which goes back when the
    /// [`Job`] is dropped. Once for each departure the dispatch closure is handed.
    ///
    /// It stands for [`members`](Pool::members), [`payload`](Pool::payload),
    /// [`answer`](Pool::answer) and [`complete`](Pool::complete) called in turn with the
    /// same departure, and ends the work however the runner leaves it, a panic included.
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
    /// // The scheduler is passed by hand here, and hands the one departure to this thread.
    /// let (pool, mut scheduler) = Pool::<String, usize>::builder(8).build();
    /// let mut ticket = pool.submit(Submission::new(Profile::write(), "hello".to_string()));
    /// let mut departures = Vec::new();
    /// scheduler.pass(Instant::now(), &mut |departure| departures.push(departure));
    ///
    /// // The runner: what each request asked for, and an answer for each.
    /// let job = pool.job(departures[0]);
    /// for member in job.members() {
    ///     if let Some(text) = member.payload() {
    ///         let _ = member.answer(text.len());
    ///     }
    /// }
    /// // Everyone aboard is told, and the slot goes back.
    /// drop(job);
    ///
    /// scheduler.pass(Instant::now(), &mut |_| unreachable!());
    /// let mut cx = Context::from_waker(Waker::noop());
    /// let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx) else {
    ///     panic!("answered")
    /// };
    /// assert_eq!(*answer, 5);
    /// ```
    ///
    /// Under a driver the dispatch closure is handed each departure, and passes it to
    /// whatever makes the job of it; [`Builder::spawn_tokio_with`](crate::Builder) has that.
    pub fn job(&self, departure: Departure) -> Job<'_, P, A> {
        Job {
            pool: self,
            departure,
        }
    }
}

/// Work a runner was handed, and holds a slot for: one request, or several that share the
/// slot as a batch. From [`Pool::job`].
///
/// The runner reads what each [member](Job::members) asked for, does the work, and answers
/// them. Dropping the job ends it: every member reads its answer, or
/// [`Outcome::Unanswered`](crate::Outcome::Unanswered) if it was given none, and the slot
/// goes back to the pool. That happens however the runner leaves, so work that panics or
/// returns early holds no slot and leaves nobody waiting.
///
/// It borrows the pool, as a [`Ticket`](crate::Ticket) does. A task that owns a handle to the
/// pool can hold a job across its awaits.
#[must_use = "dropping a job ends it at once: whoever it has not answered reads unanswered"]
pub struct Job<'a, P, A> {
    pool: &'a Pool<P, A>,
    departure: Departure,
}

impl<P, A> Job<'_, P, A> {
    /// The slot held, `1..=slots`: which connection or worker, say, the work goes through.
    /// Nothing else holds it until the job is dropped.
    pub fn slot(&self) -> u16 {
        self.departure.slot
    }

    /// The departure this job was made from, as the dispatch closure was handed it.
    pub fn departure(&self) -> &Departure {
        &self.departure
    }

    /// The requests aboard, in the order they joined. One, for work that shares nothing; each
    /// request of a batch; and for identical requests that ride together, each of them,
    /// though only the first's answer is read: the rest read that one.
    pub fn members(&self) -> impl Iterator<Item = JobMember<'_, P, A>> + '_ {
        let pool = self.pool;
        pool.members(&self.departure)
            .map(move |index| JobMember { pool, index })
    }
}

impl<P, A> Drop for Job<'_, P, A> {
    fn drop(&mut self) {
        self.pool.complete(&self.departure);
    }
}

impl<P, A> fmt::Debug for Job<'_, P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Job")
            .field("departure", &self.departure)
            .finish()
    }
}

/// One request of a [`Job`], as its runner sees it: what it asked for, and where its answer
/// goes. It borrows the job, so nothing of the work is touched once the job has ended.
pub struct JobMember<'j, P, A> {
    pool: &'j Pool<P, A>,
    index: u16,
}

impl<P, A> JobMember<'_, P, A> {
    /// The request's index, as [`Ticket::index`](crate::Ticket::index) names it.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// What the request asked for, taken out to work on: `None` the second time, and for a
    /// [ride](Pool::ride), which carries nothing.
    pub fn payload(&self) -> Option<P> {
        self.pool.payload(self.index)
    }

    /// The answer for this request. One a request: `Err` hands a second one back.
    pub fn answer(&self, answer: A) -> Result<(), A> {
        self.pool.answer(self.index, answer)
    }
}

impl<P, A> fmt::Debug for JobMember<'_, P, A> {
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
        profile::{
            Effect,
            Hold,
            Profile,
            Sharing,
            Urgency,
        },
    };

    type P = &'static str;
    type A = usize;

    /// One pass, and the departures it sent.
    fn pass(scheduler: &mut Scheduler<P, A>) -> Vec<Departure> {
        let mut departures = Vec::new();
        scheduler.pass(Instant::now(), &mut |departure| departures.push(departure));
        departures
    }

    fn cx() -> Context<'static> {
        Context::from_waker(Waker::noop())
    }

    #[test]
    fn a_job_answers_its_member_and_gives_the_slot_back_as_it_drops() {
        let (pool, mut scheduler) = Pool::<P, A>::new(1, 8, Policy::for_slots(1));
        let mut ticket = pool.submit(Submission::new(Profile::write(), "hello"));
        let departures = pass(&mut scheduler);
        let job = pool.job(departures[0]);
        assert_eq!(job.slot(), 1);
        assert_eq!(job.departure(), &departures[0]);
        let members: Vec<_> = job.members().collect();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].index(), ticket.index());
        let text = members[0].payload().expect("what it asked for");
        assert_eq!(members[0].payload(), None, "taken once");
        assert_eq!(members[0].answer(text.len()), Ok(()));
        assert_eq!(members[0].answer(0), Err(0), "answered once");
        assert_eq!(pool.ledger().busy(), 1, "held while the job lives");
        assert!(ticket.poll(&mut cx()).is_pending());
        drop(members);
        drop(job);
        assert_eq!(pool.ledger().busy(), 0, "the slot is back");
        pass(&mut scheduler);
        let Poll::Ready(Outcome::Done(answer)) = ticket.poll(&mut cx()) else {
            panic!("answered")
        };
        assert_eq!(*answer, 5);
    }

    #[test]
    fn a_job_has_every_member_of_a_batch_and_an_answer_for_each() {
        const BATCHED: Profile = Profile::new(
            Effect::ReadOnly,
            Hold::Brief,
            Sharing::Batchable,
            Urgency::Interactive,
        );
        let (pool, mut scheduler) = Pool::<P, A>::new(1, 8, Policy::for_slots(1));
        // The slot is held, so the three gather into one batch while they wait.
        let mut held = pool.submit(Submission::new(Profile::write(), "held"));
        let first = pass(&mut scheduler);
        let mut tickets: Vec<_> = ["a", "bb", "ccc"]
            .into_iter()
            .map(|text| pool.submit(Submission::new(BATCHED, text).keyed(7)))
            .collect();
        assert!(pass(&mut scheduler).is_empty());
        drop(pool.job(first[0]));
        assert_eq!(held.poll(&mut cx()), Poll::Ready(Outcome::Unanswered));
        let departures = pass(&mut scheduler);
        assert_eq!(departures.len(), 1, "one batch");
        let job = pool.job(departures[0]);
        let asked: Vec<_> = job
            .members()
            .filter_map(|member| Some((member.payload()?, member)))
            .collect();
        assert_eq!(asked.len(), 3);
        for (text, member) in &asked {
            // The last is left unanswered.
            if text.len() < 3 {
                member.answer(text.len()).unwrap();
            }
        }
        drop(asked);
        drop(job);
        pass(&mut scheduler);
        let outcomes: Vec<_> = tickets
            .iter_mut()
            .map(|ticket| match ticket.poll(&mut cx()) {
                Poll::Ready(Outcome::Done(answer)) => Some(*answer),
                Poll::Ready(Outcome::Unanswered) => None,
                other => panic!("finished: {other:?}"),
            })
            .collect();
        assert_eq!(outcomes, [Some(1), Some(2), None]);
    }

    #[test]
    fn a_runner_that_panics_holds_no_slot_and_leaves_nobody_waiting() {
        let (pool, mut scheduler) = Pool::<P, A>::new(1, 8, Policy::for_slots(1));
        let mut ticket = pool.submit(Submission::new(Profile::write(), "hello"));
        let departures = pass(&mut scheduler);
        let ran = catch_unwind(AssertUnwindSafe(|| {
            let job = pool.job(departures[0]);
            let member = job.members().next().expect("the one aboard");
            let _text = member.payload();
            panic!("the work failed");
        }));
        assert!(ran.is_err());
        assert_eq!(pool.ledger().busy(), 0, "the slot came back as it unwound");
        pass(&mut scheduler);
        assert_eq!(ticket.poll(&mut cx()), Poll::Ready(Outcome::Unanswered));
        // And the pool goes on.
        let mut next = pool.submit(Submission::new(Profile::write(), "next"));
        let departures = pass(&mut scheduler);
        let job = pool.job(departures[0]);
        for member in job.members() {
            member.answer(1).unwrap();
        }
        drop(job);
        pass(&mut scheduler);
        assert!(matches!(
            next.poll(&mut cx()),
            Poll::Ready(Outcome::Done(answer)) if *answer == 1
        ));
    }
}

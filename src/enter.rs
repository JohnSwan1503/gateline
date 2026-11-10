//! PROTOTYPE: keyed work the callers run. See [`Pool::enter`](crate::Pool::enter).

use core::{
    future::Future,
    mem,
    pin::Pin,
    task::{
        Context,
        Poll,
    },
};

use crate::{
    pool::{
        Answer,
        Outcome,
        Pool,
        Ringer,
        Ticket,
        complete,
        leave,
        lost,
    },
    scheduler::Departure,
};

/// What an entered request resolves to.
pub enum Turn<'a, P, A> {
    /// This caller leads: it holds the slot and runs the work for everyone aboard.
    Lead(Lead<'a, P, A>),
    /// A leader ran it: its answer, read in place.
    Done(Answer<'a, P, A>),
    /// A leader ran it and answered nothing.
    Unanswered,
    /// Turned away before any trip.
    Refused,
}

/// The leader's hold on its trip: the slot, and the members aboard. [`finish`](Lead::finish)
/// completes the trip. Dropping it without finishing, as a cancelled or panicking leader does,
/// loses the trip: the scheduler re-leads it or ends it, by the policy's
/// [`on_lost`](crate::Policy::on_lost).
#[must_use = "dropping a lead without `finish` loses the trip"]
pub struct Lead<'a, P, A> {
    pool: &'a Pool<P, A>,
    /// The trip as granted. Its `leader` is this caller's own request.
    departure: Departure,
    /// The trip's first member, whose cell its riders read. This caller's own request unless
    /// the trip was re-led.
    head: u16,
    finished: bool,
}

impl<P, A> Lead<'_, P, A> {
    pub fn slot(&self) -> u16 {
        self.departure.slot
    }

    /// This caller's own request.
    pub fn me(&self) -> u16 {
        self.departure.leader
    }

    /// The members aboard, the first first, in the order they joined. A member whose caller
    /// has gone is still among them.
    pub fn members(&self) -> impl Iterator<Item = u16> + '_ {
        self.pool.members(&Departure {
            leader: self.head,
            ..self.departure
        })
    }

    /// What `member` asked for, lent: it stays in its cell, so a trip re-led after this leader
    /// still has it.
    pub fn payload(&self, member: u16) -> Option<&P>
    where
        P: Sync,
    {
        // SAFETY: nothing takes a payload from under a trip a caller leads: the dispatch
        // closure never sees it, and the cell is cleared only as its request is released,
        // after the finish, which comes after this lead completes the trip.
        unsafe { self.pool.shared().requests.record(member).payload.peek() }
    }

    /// The answer every rider of the trip reads. `Err` hands it back if one is there already,
    /// as when a leader before this one answered and then went away.
    pub fn answer(&self, answer: A) -> Result<(), A> {
        self.pool.answer(self.head, answer)
    }

    /// The answer for one member of a batch.
    pub fn answer_member(&self, member: u16, answer: A) -> Result<(), A> {
        self.pool.answer(member, answer)
    }

    /// The trip is done: its members read their answers, and the slot goes back.
    pub fn finish(mut self) {
        self.finished = true;
        let shared = self.pool.shared();
        leave(shared, self.departure.leader);
        complete(shared, &self.departure, Ringer::RunsOn);
    }
}

impl<P, A> Drop for Lead<'_, P, A> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Gone mid-flight. Cancelled first, so the scheduler passes this request over as it
        // looks for the next leader.
        let shared = self.pool.shared();
        shared.requests.get(self.departure.leader).word().cancel();
        leave(shared, self.departure.leader);
        lost(shared, self.departure.trip, Ringer::RunsOn);
    }
}

/// An entered request, until it resolves.
pub struct Entering<'a, P, A> {
    ticket: Option<Ticket<'a, P, A>>,
}

impl<'a, P, A> Entering<'a, P, A> {
    pub(crate) fn new(ticket: Ticket<'a, P, A>) -> Entering<'a, P, A> {
        Entering {
            ticket: Some(ticket),
        }
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Turn<'a, P, A>>
    where
        A: Sync,
    {
        let ticket = self.ticket.as_mut().expect("polled after it resolved");
        let (pool, index) = (ticket.pool(), ticket.index());
        let node = pool.shared().requests.get(index);
        // SAFETY: the one poller of this index: this future, by `&mut self`.
        unsafe { node.register(cx.waker()) };
        if let Some(departure) = node.lease().granted(index) {
            // The lead holds the request's claim from here.
            mem::forget(self.ticket.take());
            let head = pool.shared().heads[usize::from(departure.trip)]
                .load(core::sync::atomic::Ordering::Relaxed);
            return Poll::Ready(Turn::Lead(Lead {
                pool,
                departure,
                head,
                finished: false,
            }));
        }
        match ticket.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(outcome) => {
                let turn = match outcome {
                    Outcome::Done(answer) => Turn::Done(answer),
                    Outcome::Unanswered => Turn::Unanswered,
                    Outcome::Refused => Turn::Refused,
                };
                self.release();
                Poll::Ready(turn)
            }
        }
    }

    /// Give the request up. A grant this finds was never run: the trip is lost, and the
    /// scheduler re-leads it or ends it.
    fn release(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let (pool, index) = (ticket.pool(), ticket.index());
        mem::forget(ticket);
        let shared = pool.shared();
        let node = shared.requests.get(index);
        node.word().cancel();
        let granted = node.lease().leave(index);
        leave(shared, index);
        if let Some(departure) = granted {
            lost(shared, departure.trip, Ringer::RunsOn);
        }
    }
}

impl<'a, P, A: Sync> Future for Entering<'a, P, A> {
    type Output = Turn<'a, P, A>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Turn<'a, P, A>> {
        Entering::poll(self.get_mut(), cx)
    }
}

impl<P, A> Drop for Entering<'_, P, A> {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        task::{
            Context,
            Poll,
            Waker,
        },
        time::Instant,
    };

    use super::*;
    use crate::{
        Policy,
        Scheduler,
        Submission,
        policy::Lost,
        profile::Profile,
    };

    fn pass(scheduler: &mut Scheduler<u64, u64>) {
        scheduler.pass(Instant::now, &mut |_| {
            unreachable!("callers run their own work")
        });
    }

    fn poll<'a>(entering: &mut Entering<'a, u64, u64>) -> Poll<Turn<'a, u64, u64>> {
        entering.poll(&mut Context::from_waker(Waker::noop()))
    }

    fn lead<'a>(entering: &mut Entering<'a, u64, u64>) -> Lead<'a, u64, u64> {
        match poll(entering) {
            Poll::Ready(Turn::Lead(lead)) => lead,
            _ => panic!("leads"),
        }
    }

    fn read() -> Submission<u64> {
        Submission::new(Profile::read(), 7).keyed(7)
    }

    #[test]
    fn the_first_caller_leads_and_the_rest_read_its_answer() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read()).unwrap();
        let mut b = pool.enter(read()).unwrap();
        pass(&mut scheduler);
        assert!(poll(&mut b).is_pending(), "a rider waits for its leader");
        let leader = lead(&mut a);
        assert_eq!(leader.members().count(), 2);
        assert_eq!(leader.payload(leader.me()), Some(&7), "lent, not taken");
        assert_eq!(leader.answer(8), Ok(()));
        leader.finish();
        pass(&mut scheduler);
        let Poll::Ready(Turn::Done(answer)) = poll(&mut b) else {
            panic!("the rider reads the leader's answer")
        };
        assert_eq!(*answer, 8);
        drop(answer);
        assert_eq!(pool.ledger().busy(), 0, "the slot is back");
    }

    #[test]
    fn a_read_whose_leader_goes_away_is_led_by_the_next_caller() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read()).unwrap();
        let mut b = pool.enter(read()).unwrap();
        let mut c = pool.enter(read()).unwrap();
        pass(&mut scheduler);
        let first = lead(&mut a);
        let slot = first.slot();
        drop(first);
        drop(a);
        pass(&mut scheduler);
        let second = lead(&mut b);
        assert_eq!(second.slot(), slot, "the trip keeps its slot");
        assert_eq!(pool.ledger().busy(), 1, "and holds it throughout");
        assert_eq!(second.payload(second.me()), Some(&7));
        assert_eq!(second.answer(9), Ok(()));
        second.finish();
        pass(&mut scheduler);
        let Poll::Ready(Turn::Done(answer)) = poll(&mut c) else {
            panic!("the last rider reads the second leader's answer")
        };
        assert_eq!(*answer, 9);
        drop(answer);
        drop((b, c));
        pass(&mut scheduler);
        assert_eq!(pool.ledger().busy(), 0);
    }

    #[test]
    fn a_member_that_gives_up_as_it_is_made_leader_passes_the_trip_on() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read()).unwrap();
        let b = pool.enter(read()).unwrap();
        let mut c = pool.enter(read()).unwrap();
        pass(&mut scheduler);
        drop(lead(&mut a));
        pass(&mut scheduler);
        // `b` was granted the trip, and goes away without ever polling.
        drop(b);
        pass(&mut scheduler);
        let third = lead(&mut c);
        assert_eq!(third.answer(3), Ok(()));
        third.finish();
        pass(&mut scheduler);
        assert_eq!(pool.ledger().busy(), 0);
    }

    #[test]
    fn a_lost_trip_with_nobody_left_gives_its_slot_back() {
        let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
        let mut a = pool.enter(read()).unwrap();
        let b = pool.enter(read()).unwrap();
        pass(&mut scheduler);
        drop(b);
        drop(lead(&mut a));
        pass(&mut scheduler);
        assert_eq!(pool.ledger().busy(), 0, "abandoned, and the slot is back");
        let mut next = pool.enter(read()).unwrap();
        pass(&mut scheduler);
        lead(&mut next).finish();
    }

    #[test]
    fn a_write_whose_leader_goes_away_reads_unanswered_unless_the_policy_re_leads_it() {
        let write = || Submission::new(Profile::write_batched(), 1).keyed(5);
        for (on_lost, releads) in [
            (Policy::for_slots(1).on_lost, false),
            ((|_| Lost::Relead) as fn(Profile) -> Lost, true),
        ] {
            let mut policy = Policy::for_slots(1);
            policy.on_lost = on_lost;
            let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, policy);
            let mut a = pool.enter(write()).unwrap();
            let mut b = pool.enter(write()).unwrap();
            pass(&mut scheduler);
            drop(lead(&mut a));
            pass(&mut scheduler);
            match poll(&mut b) {
                Poll::Ready(Turn::Lead(second)) => {
                    assert!(releads, "the default ends a lost write");
                    second.finish();
                }
                Poll::Ready(Turn::Unanswered) => assert!(!releads, "asked to re-lead"),
                _ => panic!("resolved one way or the other"),
            }
            pass(&mut scheduler);
            assert_eq!(pool.ledger().busy(), 0);
        }
    }

    /// Callers on a multi-thread runtime pile onto a few keys, and leaders go away mid-flight
    /// at random: every caller still resolves, every answer is the key's, and the slots all
    /// come back.
    #[cfg(feature = "tokio")]
    #[test]
    fn stress_leaders_that_go_away_strand_nobody() {
        use std::sync::{
            Arc,
            atomic::{
                AtomicU64,
                Ordering,
            },
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, scheduler) = Pool::<u64, u64>::new(4, 256, Policy::for_slots(4));
            let handle = crate::driver::tokio::spawn(pool.clone(), scheduler, |_| {
                unreachable!("callers run their own work")
            });
            let (led, lost_leads, rode) = (
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
                Arc::new(AtomicU64::new(0)),
            );
            let tasks: Vec<_> = (0..16u64)
                .map(|task| {
                    let pool = pool.clone();
                    let (led, lost_leads, rode) =
                        (Arc::clone(&led), Arc::clone(&lost_leads), Arc::clone(&rode));
                    tokio::spawn(async move {
                        let mut seed = 0x9e37_79b9_7f4a_7c15u64 ^ (task + 1);
                        for _ in 0..2_000 {
                            seed ^= seed << 13;
                            seed ^= seed >> 7;
                            seed ^= seed << 17;
                            let key = 1 + seed % 3;
                            let entering = loop {
                                let asked = Submission::new(Profile::read(), key).keyed(key);
                                match pool.enter(asked) {
                                    Ok(entering) => break entering,
                                    Err(_) => tokio::task::yield_now().await,
                                }
                            };
                            match entering.await {
                                Turn::Lead(lead) => {
                                    tokio::task::yield_now().await;
                                    if seed.is_multiple_of(4) {
                                        // Gone mid-flight.
                                        drop(lead);
                                        lost_leads.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        let _ = lead.answer(key * 10);
                                        lead.finish();
                                        led.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Turn::Done(answer) => {
                                    assert_eq!(*answer, key * 10, "the key's answer");
                                    rode.fetch_add(1, Ordering::Relaxed);
                                }
                                // Every leader of its trip went away.
                                Turn::Unanswered => {}
                                Turn::Refused => panic!("nothing refuses a read with room"),
                            }
                        }
                    })
                })
                .collect();
            for task in tasks {
                tokio::time::timeout(std::time::Duration::from_secs(60), task)
                    .await
                    .expect("a caller was stranded")
                    .unwrap();
            }
            // The last completions may still be on their way to the scheduler.
            for _ in 0..200 {
                if pool.ledger().busy() == 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            assert_eq!(pool.ledger().busy(), 0, "every slot came back");
            assert!(led.load(Ordering::Relaxed) > 0 && lost_leads.load(Ordering::Relaxed) > 0);
            handle.stop();
            handle.join().await.unwrap();
        });
    }
}

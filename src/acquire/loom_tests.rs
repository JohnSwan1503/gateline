use core::task::Waker;

use loom::{
    sync::{
        Arc,
        atomic::AtomicUsize,
    },
    thread,
};

use super::{
    flight::*,
    give_back::*,
    grant::*,
    line::*,
    sole_waiter::*,
    take::*,
    *,
};
use crate::{
    node::Node,
    pool::release,
    profile::Priority,
    queue::{
        Entry,
        ring,
    },
    scheduler::Dispatch,
    status::{
        AtomicPoolStatus,
        Limit,
        PoolStatus,
        queued_bit,
    },
    sync::{
        Ordering,
        fence,
    },
    waker::UniqueWaker,
};

fn dispatch() -> Dispatch {
    Dispatch {
        group: 3,
        slot: 2,
        leader: 5,
        last: 5,
        exclusive: false,
        bypass: true,
    }
}

/// A direct dispatch the scheduler adopted is ended by its caller, and by a second end
/// from the same side, while the scheduler reads what it stands on: one end takes, and the
/// slot is in the word whichever comes first.
#[test]
fn loom_a_direct_dispatch_ends_once_and_keeps_its_slot() {
    loom::model(|| {
        let word = Arc::new(AtomicGrant::new());
        word.reset_direct(2, 5, false);
        let scheduler = {
            let word = Arc::clone(&word);
            thread::spawn(move || word.adopted_slot())
        };
        let again = {
            let word = Arc::clone(&word);
            thread::spawn(move || word.conclude(false))
        };
        let ended = word.conclude(false);
        assert_eq!(
            scheduler.join().unwrap(),
            (2, false),
            "its slot, ended or not"
        );
        assert!(
            ended.is_some() != again.join().unwrap().is_some(),
            "ended exactly once"
        );
        assert!(
            word.conclude(true).is_none(),
            "and never from the runner's side"
        );
        assert_eq!(word.adopted_slot(), (2, false));
    });
}

/// The scheduler adopts a direct dispatch of work that shares nothing, for a follower, while
/// its runner ends it: the end finds it adopted exactly when the adoption took. Never a
/// dispatch both ended alone and followed, never one neither of them ends.
#[test]
fn loom_a_followed_dispatch_is_adopted_or_ended_alone_never_both() {
    loom::model(|| {
        let word = Arc::new(AtomicGrant::new());
        word.reset_direct(2, 5, true);
        let scheduler = {
            let word = Arc::clone(&word);
            thread::spawn(move || word.adopt())
        };
        let ended = word.conclude(true).map(|ended| ended.adopted);
        let adopted = scheduler.join().unwrap();
        assert_eq!(ended, Some(adopted), "ended {ended:?}, adopted {adopted}");
        assert!(!word.adopt(), "over: nothing to adopt");
        assert_eq!(word.adopted_slot(), (2, true));
    });
}

/// The scheduler hands a slot to the leader of a flight that waited for it, while that
/// leader's caller gives up: exactly one of them ends the flight. The caller, if its swap
/// finds the grant, slot and all; or the scheduler, if its swap finds word that the
/// caller went. And until it is granted the request reads as a flight's leader to the
/// scheduler, gone or not, so the flight it began is never left standing.
#[test]
fn loom_a_flight_granted_as_its_leader_gives_up_is_ended_by_one_of_them() {
    loom::model(|| {
        let word = Arc::new(AtomicGrant::new());
        word.wait_flight();
        let scheduler = {
            let word = Arc::clone(&word);
            thread::spawn(move || {
                let leads = word.leads_waiting_flight();
                (leads, word.grant_flight(2, 5, true))
            })
        };
        let found = word.leave(5);
        let (leads, there) = scheduler.join().unwrap();
        assert!(leads, "a leader that gave up is still its flight's leader");
        assert_eq!(
            there,
            found.is_some(),
            "the scheduler found the caller there exactly if the caller found the grant"
        );
        if let Some(dispatch) = found {
            assert_eq!(
                (
                    dispatch.group,
                    dispatch.slot,
                    dispatch.leader,
                    dispatch.bypass
                ),
                (0, 2, 5, true),
                "the grant whole"
            );
            word.restore_ended(&dispatch);
            assert_eq!(word.flight_lost(), (2, true));
            assert!(word.conclude(false).is_none(), "over: ended once");
        }
    });
}

/// A flight ends while the caller of a request on its list polls or gives up. The
/// request is counted as a reader of its leader's cell, and told whose cell it reads,
/// before the finish its caller's poll goes by; so a caller that sees it finished reads
/// the leader's cell under a claim, and takes that claim over for its response. Each of
/// the two requests is freed exactly once, by whoever is last out, and the leader's
/// never before the follower is done with its cell.
#[test]
fn loom_a_follower_reads_its_leaders_cell_under_a_claim_and_each_is_freed_once() {
    use crate::{
        node::Submission,
        profile::Profile,
    };

    loom::model(|| {
        let nodes: Arc<[Node; 2]> = Arc::new([Node::new(), Node::new()]);
        let asked = Submission::new(Profile::read(), ());
        // The leader's `Leader` holds its claim; the follower's ticket holds its own.
        nodes[0].reset_as(&asked, 0, true);
        nodes[1].reset_as(&asked, 0, true);
        let freed = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        // What a caller does once it has seen its request finished: its response takes
        // over its claim on the leader's cell, its own index goes, and then the response.
        fn read(nodes: &[Node; 2], freed: &[AtomicUsize; 2]) {
            use loom::sync::atomic::Ordering::Relaxed;
            assert_eq!(
                nodes[1].leader(),
                1,
                "finished before it was told whose cell"
            );
            assert_eq!(
                freed[0].load(Relaxed),
                0,
                "the cell was freed under its reader"
            );
            // Its claim on the cell is its own, counted before it could come here: with
            // the leader's `Leader` still claimed beside it, or the leader finished and out.
            let cell = nodes[0].readers().load();
            assert!(
                cell.finished || cell.count >= 2,
                "it reads its leader's cell on the leader's own claim: {cell:?}"
            );
            nodes[1].set_leader(0);
            if nodes[1].readers().leave_frees() {
                freed[1].fetch_add(1, Relaxed);
            }
            if nodes[0].readers().leave_frees() {
                freed[0].fetch_add(1, Relaxed);
            }
        }
        let leader = {
            let (nodes, freed) = (Arc::clone(&nodes), Arc::clone(&freed));
            thread::spawn(move || {
                use loom::sync::atomic::Ordering::Relaxed;
                // `finish_flight`, for the one request on the list, then the leader's own end.
                if share_response(&nodes[0], &nodes[1], 1).deserted() {
                    // Its caller had gone: released here, which leaves the leader's cell.
                    freed[1].fetch_add(1, Relaxed);
                    if nodes[0].readers().leave_frees() {
                        freed[0].fetch_add(1, Relaxed);
                    }
                }
                nodes[0].readers().finish();
                if nodes[0].readers().leave_frees() {
                    freed[0].fetch_add(1, Relaxed);
                }
            })
        };
        // The follower's caller: it polls, and reads if it finds the request finished; or,
        // in the other half of the runs loom makes, it gives up without a poll.
        let polled = nodes[1].readers().load().finished;
        if polled {
            read(&nodes, &freed);
        }
        leader.join().unwrap();
        if !polled {
            // Woken by the finish: it polls now.
            read(&nodes, &freed);
        }
        use loom::sync::atomic::Ordering::Relaxed;
        assert_eq!(freed[0].load(Relaxed), 1, "the leader's index, once");
        assert_eq!(freed[1].load(Relaxed), 1, "the follower's index, once");
    });
}

/// The same, for a caller that gives its request up as the flight ends: whoever is last
/// out of the request frees it, its caller or the party that finishes it, and the
/// leader's cell is left once on its account either way.
#[test]
fn loom_a_follower_that_gives_up_as_its_flight_ends_is_freed_once() {
    use loom::sync::atomic::Ordering::Relaxed;

    use crate::{
        node::Submission,
        profile::Profile,
    };

    loom::model(|| {
        let nodes: Arc<[Node; 2]> = Arc::new([Node::new(), Node::new()]);
        let asked = Submission::new(Profile::read(), ());
        nodes[0].reset_as(&asked, 0, true);
        nodes[1].reset_as(&asked, 0, true);
        let freed = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        // `pool::release`, of the follower: out of its leader's cell, if it reads one.
        fn release(nodes: &[Node; 2], freed: &[AtomicUsize; 2]) {
            freed[1].fetch_add(1, Relaxed);
            if nodes[1].leader() != 0 && nodes[0].readers().leave_frees() {
                freed[0].fetch_add(1, Relaxed);
            }
        }
        let leader = {
            let (nodes, freed) = (Arc::clone(&nodes), Arc::clone(&freed));
            thread::spawn(move || {
                if share_response(&nodes[0], &nodes[1], 1).deserted() {
                    release(&nodes, &freed);
                }
                nodes[0].readers().finish();
                if nodes[0].readers().leave_frees() {
                    freed[0].fetch_add(1, Relaxed);
                }
            })
        };
        // The caller drops its entry: one leave, and the release if it was the last out.
        if nodes[1].readers().leave_frees() {
            release(&nodes, &freed);
        }
        leader.join().unwrap();
        assert_eq!(freed[0].load(Relaxed), 1, "the leader's index, once");
        assert_eq!(freed[1].load(Relaxed), 1, "the follower's index, once");
    });
}

/// The scheduler grants while the caller gives up: exactly one of them completes the
/// dispatch, and the one that does has all of it.
#[test]
fn loom_a_grant_and_a_leave_complete_once() {
    loom::model(|| {
        let word = Arc::new(AtomicGrant::new());
        word.reset(true);
        let completed = Arc::new(AtomicUsize::new(0));
        let scheduler = {
            let (word, completed) = (Arc::clone(&word), Arc::clone(&completed));
            thread::spawn(move || {
                if !word.grant(&dispatch()) {
                    completed.fetch_add(1, Ordering::AcqRel);
                }
            })
        };
        if let Some(granted) = word.leave(5) {
            assert_eq!(granted, dispatch(), "the whole dispatch");
            completed.fetch_add(1, Ordering::AcqRel);
        }
        scheduler.join().unwrap();
        assert_eq!(completed.load(Ordering::Acquire), 1);
    });
}

/// A group's leader went away, and the scheduler offers the group to the two members still
/// in it, in order, while the first gives up, as a caller dropping its request does:
/// cancel, then leave. If the first found the grant in its leave, the group is lost again,
/// and the scheduler offers it once more. Then exactly one thing has become of the group:
/// the second member leads it, and holds the whole dispatch, and the first never runs it.
///
/// A grant swapped in over a caller's `GONE` stays in its word. Nobody reads it: the
/// caller's one look at the word after it cancels is the swap of its leave, which came
/// before, and the scheduler was told by its own swap that the caller had gone.
#[test]
fn loom_a_lost_group_is_led_by_one_member_that_stays() {
    use crate::{
        node::Submission,
        profile::Profile,
    };

    /// The scheduler's walk over the members: the one that took the offer, if any did.
    fn offered(members: &[Node; 2]) -> Option<usize> {
        members.iter().position(|node| offer(node, &dispatch()))
    }

    loom::model(|| {
        let members = Arc::new([Node::new(), Node::new()]);
        for node in members.iter() {
            node.reset_as(&Submission::new(Profile::read(), ()), 0, true);
        }
        let first = {
            let members = Arc::clone(&members);
            thread::spawn(move || {
                members[0].word().cancel();
                members[0].grant().leave(5)
            })
        };
        let took = offered(&members);
        let found = first.join().unwrap();
        let leads = match (took, found) {
            // The first was offered the group and found it as it left: lost again, and its
            // to report. It is cancelled now, so the next offer passes it over.
            (Some(0), Some(granted)) => {
                assert_eq!(granted, dispatch(), "the whole dispatch");
                offered(&members)
            }
            // Gone first, or passed over as cancelled: the first offer went on to the
            // second.
            (took, None) => took,
            (took, Some(_)) => panic!("a grant found by a member offered nothing: {took:?}"),
        };
        assert_eq!(leads, Some(1), "the member that stayed leads");
        assert_eq!(members[1].grant().granted(5), Some(dispatch()));
        assert!(
            !offer(&members[0], &dispatch()),
            "and the one that went is never offered it again"
        );
    });
}

/// The same, with nobody else in it: the member that gives up either leaves before the
/// offer, which then finds nobody and the scheduler ends the group, or finds the grant and
/// reports the group lost, and the offer after that finds nobody. Ended once either way.
#[test]
fn loom_a_lost_group_nobody_stays_for_is_ended_once() {
    use crate::{
        node::Submission,
        profile::Profile,
    };

    loom::model(|| {
        let node = Arc::new(Node::new());
        node.reset_as(&Submission::new(Profile::read(), ()), 0, true);
        let caller = {
            let node = Arc::clone(&node);
            thread::spawn(move || {
                node.word().cancel();
                node.grant().leave(5).is_some()
            })
        };
        let took = offer(&node, &dispatch());
        let leader_lost_again = caller.join().unwrap();
        assert_eq!(
            took, leader_lost_again,
            "a grant taken is a grant found, and reported"
        );
        // The scheduler ends the group when an offer finds nobody: the first, or the one
        // the report asks for.
        assert!(!offer(&node, &dispatch()), "cancelled: passed over");
    });
}

/// The scheduler grants while the caller polls: a caller that reads no grant is woken, so
/// it reads it on the poll after.
#[test]
fn loom_a_grant_is_seen_or_woken_for() {
    use std::{
        sync::atomic::AtomicBool,
        task::{
            Wake,
            Waker,
        },
    };

    use crate::waker::UniqueWaker;

    struct Flag(AtomicBool);

    impl Wake for Flag {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    loom::model(|| {
        let word = Arc::new(AtomicGrant::new());
        word.reset(true);
        let waker = Arc::new(UniqueWaker::new());
        let scheduler = {
            let (word, waker) = (Arc::clone(&word), Arc::clone(&waker));
            thread::spawn(move || {
                assert!(word.grant(&dispatch()));
                waker.wake();
            })
        };
        let flag = std::sync::Arc::new(Flag(AtomicBool::new(false)));
        // SAFETY: the one poller, registering once, with nothing before it.
        unsafe { waker.register(&Waker::from(std::sync::Arc::clone(&flag))) };
        let seen = word.granted(5).is_some();
        scheduler.join().unwrap();
        assert!(
            seen || flag.0.load(std::sync::atomic::Ordering::Acquire),
            "neither saw the grant nor was woken for it"
        );
    });
}

const I: Priority = Priority::Interactive;

/// A give-back claims from the line while the first place is claimed by another, and the
/// scheduler closes the line and opens it again with whoever was left and one more, as long as
/// it was: everyone is claimed once, whichever opening they are claimed in, and nobody is
/// lost between the two.
#[test]
fn loom_everyone_in_line_is_claimed_once_across_a_closing() {
    /// As `look_along` does, less its look at the pool, which moves nothing here.
    fn next(line: &Line) -> Option<u16> {
        loop {
            let front = line.front(I)?;
            if line.claim(front) {
                return Some(front.index);
            }
        }
    }

    loom::model(|| {
        let line = Arc::new(Line::new(2));
        line.put(0, 5);
        line.put(1, 6);
        line.open(2, I, 1, false, 1);
        let giver = {
            let line = Arc::clone(&line);
            thread::spawn(move || next(&line))
        };
        let mut claimed: Vec<u16> = next(&line).into_iter().collect();
        let mut left: Vec<u16> = [5, 6][line.close()..].to_vec();
        if left.len() < 2 {
            left.push(7);
        }
        for (place, &index) in left.iter().enumerate() {
            line.put(place, index);
        }
        line.open(left.len(), I, 1, false, 2);
        claimed.extend(giver.join().unwrap());
        while let Some(index) = next(&line) {
            claimed.push(index);
        }
        claimed.sort_unstable();
        assert!(claimed == [5, 6] || claimed == [5, 6, 7], "{claimed:?}");
    });
}

/// An acquire is pushed behind a rank that is marked, and goes by the mark, while the one slot
/// goes back and the scheduler ticks, finds nothing at the rank and clears it. Then the
/// scheduler has seen the push, or has been woken to.
#[test]
fn loom_an_acquire_that_rests_on_a_mark_is_not_slept_beside() {
    loom::model(|| {
        let limit = Limit::slots(1);
        let words = Arc::new((
            AtomicPoolStatus::new(PoolStatus::new(1).taken(1).with_queued(queued_bit(I))),
            crate::queue::AtomicParkState::new(),
            PublishedPolicy::new([limit; 4], |_| true),
            AtomicUsize::new(0),
        ));
        let pusher = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                // The ring's publishing store.
                words.3.store(1, Ordering::Release);
                !rests_on_mark(&words.0, I, limit) && words.1.notify()
            })
        };
        let giver = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                let prior = words.0.release(1);
                wanted(prior, 1, &words.2) && words.1.notify()
            })
        };
        let mut seen = false;
        // At most as many ticks as there may be notifications, and the first.
        for _ in 0..4 {
            words.1.begin_tick();
            fence(Ordering::SeqCst);
            seen |= words.3.load(Ordering::Acquire) == 1;
            if !seen
                && unmark(&words.0, queued_bit(I), |_| {
                    words.3.load(Ordering::Acquire) == 1
                })
            {
                words.1.notify();
            }
            if words.1.park() {
                break;
            }
        }
        let woken = pusher.join().unwrap() | giver.join().unwrap();
        assert!(seen || woken, "asleep beside a request, with a slot free");
    });
}

/// Critical work is pushed as a tick that has not seen it opens a line of interactive work.
/// Once both are done the line is closed again, or the critical rank is marked, and either
/// keeps the next slot from going along the line.
#[test]
fn loom_a_line_opened_past_critical_work_is_closed_or_held_up() {
    loom::model(|| {
        let words = Arc::new((
            Line::new(1),
            AtomicPoolStatus::new(PoolStatus::new(1).taken(1).with_queued(queued_bit(I))),
            crate::queue::AtomicParkState::new(),
            PublishedPolicy::new([Limit::slots(1); 4], |_| true),
        ));
        let pusher = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                // `Shared::notify_pushed`.
                words.2.notify();
                fence(Ordering::SeqCst);
                if words.0.stands() {
                    words.1.queue(queued_bit(Priority::Critical));
                }
            })
        };
        // The end of `Scheduler::open_line`.
        words.0.put(0, 5);
        words.0.open(1, I, 1, true, 1);
        fence(Ordering::SeqCst);
        if words.2.is_notified() {
            words.0.close();
        }
        pusher.join().unwrap();
        // `look_along` goes by the marks, the most urgent first.
        let marked = words.1.load().queued() & queued_bit(Priority::Critical) != 0;
        assert!(
            marked || words.0.front(I).is_none(),
            "a slot would go along the line past critical work"
        );
    });
}

/// A waker that says whether it was woken, and how many of it there are.
struct Flag(std::sync::atomic::AtomicBool);

impl std::task::Wake for Flag {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

impl Flag {
    fn new() -> (std::sync::Arc<Flag>, Waker) {
        let flag = std::sync::Arc::new(Flag(std::sync::atomic::AtomicBool::new(false)));
        let waker = Waker::from(std::sync::Arc::clone(&flag));
        (flag, waker)
    }

    fn is_up(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// An acquire's grant word and its waker's slot.
struct Waiting(AtomicGrant, UniqueWaker);

impl Waiting {
    fn new() -> Arc<Waiting> {
        let waiting = Waiting(AtomicGrant::new(), UniqueWaker::new());
        waiting.0.want_slot();
        Arc::new(waiting)
    }

    /// As `poll_waiting` does: the word, once it says how the acquire came out.
    ///
    /// ## Safety
    ///
    /// The caller is the one poller.
    unsafe fn poll(&self, waker: &Waker) -> Option<u64> {
        let mut word = self.0.load();
        if word & !ARMED == BARE {
            // SAFETY: the caller's promise.
            word = unsafe { self.0.wait(&self.1, word, waker) }?;
        }
        if word & TAKING != 0 {
            waker.wake_by_ref();
            return None;
        }
        Some(word)
    }
}

/// An acquire is handed a slot as its caller polls it with one waker and then with another.
/// The caller finds the slot, or the last waker it came with is woken. Once it has found it,
/// the index is its own: it frees it, and the next acquire to claim it waits in the same
/// slot, which loom checks nobody else still touches. No waker is kept anywhere.
#[test]
fn loom_an_acquire_handed_a_slot_sees_it_or_its_last_waker_is_woken() {
    loom::model(|| {
        let waiting = Waiting::new();
        let giver = {
            let waiting = Arc::clone(&waiting);
            thread::spawn(move || assert!(waiting.0.hand(&waiting.1, 1), "its caller stays"))
        };
        let flags = [Flag::new(), Flag::new()];
        let mut found = None;
        let mut last = 0;
        for (n, (_, waker)) in flags.iter().enumerate() {
            last = n;
            // SAFETY: the one poller.
            found = unsafe { waiting.poll(waker) };
            if found.is_some() {
                break;
            }
        }
        let seen = found.is_some();
        if let Some(word) = found {
            assert_eq!(granted_as(word, 5), Some(Granted::Slot(1)));
            // The index's next life.
            let (_, next) = Flag::new();
            waiting.0.want_slot();
            // SAFETY: the one poller, and then no more.
            unsafe {
                assert!(waiting.poll(&next).is_none());
                assert!(waiting.0.give_up(&waiting.1, 5).is_none());
            }
        }
        giver.join().unwrap();
        assert!(
            seen || flags[last].0.is_up(),
            "neither saw the slot nor was woken"
        );
        for (flag, waker) in flags {
            drop(waker);
            assert_eq!(std::sync::Arc::strong_count(&flag), 1, "a waker was kept");
        }
    });
}

/// An acquire is handed a slot as its caller, which has polled it, gives up: one of the two has
/// the slot and the request to see to, and never both or neither. No waker is kept.
#[test]
fn loom_an_acquire_handed_a_slot_as_it_gives_up_is_finished_once() {
    for polls in 0..=1 {
        loom::model(move || {
            let waiting = Waiting::new();
            let giver = {
                let waiting = Arc::clone(&waiting);
                thread::spawn(move || waiting.0.hand(&waiting.1, 1))
            };
            let (flag, waker) = Flag::new();
            // SAFETY: the one poller, which polls no more once it gave up.
            let had = unsafe {
                if polls == 1 {
                    let _ = waiting.poll(&waker);
                }
                waiting.0.give_up(&waiting.1, 5)
            };
            let handed = giver.join().unwrap();
            assert_eq!(handed, had == Some(Granted::Slot(1)), "{had:?}");
            drop(waker);
            assert_eq!(std::sync::Arc::strong_count(&flag), 1, "a waker was kept");
        });
    }
}

/// A finisher of the index's last life comes to the waker's slot as an acquire that has claimed
/// the index begins to wait in it. The acquire is woken once it is handed its slot, or was told
/// to come back; and nothing of its waker is the finisher's to take.
#[test]
fn loom_a_late_finisher_takes_nothing_from_an_acquire() {
    loom::model(|| {
        let waiting = Waiting::new();
        let (_, stale) = Flag::new();
        // SAFETY: the one poller, of the last life and of this.
        unsafe { waiting.1.register(&stale) };
        let finisher = {
            let waiting = Arc::clone(&waiting);
            thread::spawn(move || waiting.1.wake())
        };
        let (flag, waker) = Flag::new();
        // SAFETY: the one poller.
        assert!(
            unsafe { waiting.poll(&waker) }.is_none(),
            "nobody has a slot for it"
        );
        assert!(waiting.0.hand(&waiting.1, 1));
        finisher.join().unwrap();
        assert!(flag.is_up(), "handed a slot, and never woken");
    });
}

/// The last in line has the one slot and gives it back to nobody, clearing the marks, as an
/// acquire is pushed that rests on one, and the scheduler ticks. The acquire is handed the slot,
/// or the scheduler sees it, or is woken to: it is never left beside a free slot and a
/// scheduler that sleeps. `ticks` says whether the scheduler is awake to begin with.
fn marks_cleared_as_an_acquire_comes(ticks: bool) {
    let mut model = loom::model::Builder::new();
    if ticks {
        // Three threads: a second at three preemptions, a minute and a half at five.
        model.preemption_bound = model.preemption_bound.or(Some(3));
    }
    model.check(move || {
        let limit = Limit::slots(1);
        let marked = PoolStatus::new(1).taken(1).with_queued(queued_bit(I));
        let words = Arc::new((
            AtomicPoolStatus::new(marked),
            crate::queue::AtomicParkState::new(),
            PublishedPolicy::new([limit; 4], |_| true),
            Line::new(1),
        ));
        let (queue, mut consumer) = crate::queue::Queue::new(2);
        let queue = Arc::new(queue);
        let (line, status) = (&words.3, &words.0);
        line.put(0, 4);
        line.open(1, I, 1, true, 1);
        assert!(line.claim(line.front(I).unwrap()), "it has the slot");
        consumer.open(I);
        if !ticks {
            assert!(words.1.park());
        }
        let pusher = {
            let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
            thread::spawn(move || {
                // `Shared::push_acquire`.
                let entry = Entry {
                    index: 6,
                    generation: 9,
                };
                queue.push(I, entry);
                let quiet = rests_on_mark(&words.0, I, limit)
                    || marks_quietly(&words.1, &words.0, I, limit);
                !quiet && words.1.notify()
            })
        };
        // `look_along` and `give_back_unmarked`: whether the acquire was handed the slot, and
        // whether the scheduler was woken.
        let give = {
            let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
            move || {
                let (status, park_state, published, line) = &*words;
                let ring = queue.ring(I);
                loop {
                    let pool = status.load();
                    let behind = if pool.queued() == 0 {
                        ring::Front::Closed
                    } else {
                        ring.front()
                    };
                    let word = line.used_up();
                    match (behind, word) {
                        (ring::Front::At(at), _) => {
                            if ring.claim(at) {
                                return (true, false);
                            }
                            continue;
                        }
                        (ring::Front::Empty, Some(word))
                            if word != 0 && status.release_unmarked(pool, 1) =>
                        {
                            let nobody = still_nobody(line, word, pool.queued(), |_| ring.front());
                            if !nobody {
                                status.queue(pool.queued());
                            }
                            return (false, !nobody && park_state.notify());
                        }
                        _ => {
                            let prior = status.release(1);
                            let owed = wanted(prior, 1, published);
                            return (false, owed && park_state.notify());
                        }
                    }
                }
            }
        };
        let (mut taken, mut waits) = (false, false);
        let (handed, mut woken);
        if ticks {
            let giver = thread::spawn(give);
            let mut open = true;
            // At most as many ticks as there may be notifications, and the first.
            for _ in 0..4 {
                words.1.begin_tick();
                if open {
                    // `close_rings`, and the line, which is used up.
                    consumer.close(I);
                    line.close();
                    open = false;
                }
                fence(Ordering::SeqCst);
                let mut queued = status.load().queued();
                waits |= consumer.pop_from(I).is_some();
                if waits && !taken {
                    taken = status.take(I, 1, limit).is_ok();
                    if !taken {
                        status.queue(queued_bit(I));
                        queued = 0;
                        taken = status.take(I, 1, limit).is_ok();
                    }
                }
                if queued != 0
                    && (!waits || taken)
                    && unmark(status, queued, |_| consumer.peek_from(I).is_some())
                {
                    words.1.notify();
                }
                if words.1.park() {
                    break;
                }
            }
            (handed, woken) = giver.join().unwrap();
        } else {
            (handed, woken) = give();
        }
        woken |= pusher.join().unwrap();
        assert!(!(handed && waits), "had by the scheduler and by the giver");
        let busy = status.load().busy();
        assert_eq!(busy, u16::from(handed || taken), "the one slot, once");
        assert!(
            handed || taken || woken,
            "asleep beside an acquire and a free slot: {:?}",
            status.load()
        );
    });
}

#[test]
fn loom_marks_cleared_as_an_acquire_rests_on_one_are_put_back() {
    marks_cleared_as_an_acquire_comes(false);
}

#[test]
fn loom_marks_cleared_as_an_acquire_comes_and_the_scheduler_ticks_strand_nobody() {
    marks_cleared_as_an_acquire_comes(true);
}

/// The scheduler goes, and the pool closes, as an acquire that read it open comes to wait
/// for its one slot, which is held and does not come back: by the sole waiter's place
/// (`marked` and `occupied` both down), by its rank's mark (`marked`), or by a mark it
/// makes itself, the place being somebody else's (`occupied`). However the two cross,
/// the acquire is refused, once, and so is whoever stood in the place: by the tick the
/// scheduler makes as it goes, or by one the acquire makes in its place, having found
/// the pool closed once it waited and nobody to wake.
fn a_pool_closes_as_an_acquire_comes_to_wait(marked: bool, occupied: bool) {
    /// `Shared::shed_floor`'s bit for a closed pool.
    const SHUT: u8 = 1 << 7;
    /// Somebody else's request, in the sole waiter's place.
    const OTHER: u64 = 7 | 1 << 16 | 2 << 32 | 3 << 48;
    loom::model(move || {
        let limit = Limit::slots(1);
        let held = PoolStatus::new(1).taken(1);
        let words = Arc::new((
            AtomicPoolStatus::new(if marked {
                held.with_queued(queued_bit(I))
            } else {
                held
            }),
            crate::queue::AtomicParkState::new(),
            PublishedPolicy::new([limit; 4], |_| true),
            SoleWaiter::new(),
            crate::sync::AtomicU8::new(0),
            // How many requests were refused.
            AtomicUsize::new(0),
        ));
        let (queue, consumer) = crate::queue::Queue::new(2);
        let queue = Arc::new(queue);
        let consumer = Arc::new(loom::sync::Mutex::new(consumer));
        if occupied {
            assert!(words.3.publish(OTHER));
        }
        // As under a driver that sleeps.
        assert!(words.1.park());
        // `Shared::tick_closed`, and `Core::tick_closed` for what there is here: whatever
        // was pushed is refused, and whoever waits in the sole waiter's place; then the
        // marks are cleared, and the ring looked at again.
        let tick_closed = {
            let (words, consumer) = (Arc::clone(&words), Arc::clone(&consumer));
            move || {
                let (status, park_state, _, sole_waiter, _, refused) = &*words;
                let mut consumer = consumer.lock().unwrap();
                loop {
                    park_state.begin_closed();
                    fence(Ordering::SeqCst);
                    while consumer.pop_from(I).is_some() {
                        refused.fetch_add(1, Ordering::AcqRel);
                    }
                    if adopt(sole_waiter).is_some() {
                        refused.fetch_add(1, Ordering::AcqRel);
                    }
                    let stale = status.load().queued();
                    if stale != 0 && unmark(status, stale, |_| consumer.peek_from(I).is_some()) {
                        park_state.notify();
                    }
                    if park_state.park_closed() {
                        return;
                    }
                }
            }
        };
        let comer = {
            let (words, queue) = (Arc::clone(&words), Arc::clone(&queue));
            let tick_closed = tick_closed.clone();
            thread::spawn(move || {
                let (status, park_state, published, sole_waiter, shut, _) = &*words;
                let is_closed = || shut.load(Ordering::Relaxed) & SHUT != 0;
                let notify = || {
                    if park_state.notify_closed() == Some(true) {
                        tick_closed();
                    }
                };
                // `wait_as_sole_waiter` and `write_in`, by a caller that read the pool
                // open: the policy takes its work, and the pool sheds nothing.
                if !status.load().awaited()
                    && park_state.is_asleep()
                    && settle(sole_waiter, status, published, WAITER, 0) == Settled::SoleWaiter
                {
                    if is_closed() {
                        notify();
                    }
                    return;
                }
                // `Shared::push_acquire`.
                let entry = Entry {
                    index: 5,
                    generation: 9,
                };
                let quiet = push_marked(
                    Inbox {
                        queue: &queue,
                        park_state,
                        status,
                    },
                    I,
                    entry,
                    true,
                    || {
                        rests_on_mark(status, I, limit)
                            || (marks_quietly(park_state, status, I, limit) && !is_closed())
                    },
                );
                if !quiet {
                    notify();
                }
            })
        };
        // `Shared::close`, and the tick the scheduler makes as it goes.
        {
            let (status, park_state, _, _, shut, _) = &*words;
            shut.fetch_or(SHUT, Ordering::AcqRel);
            park_state.close();
            status.look();
        }
        tick_closed();
        comer.join().unwrap();
        let (status, park_state, _, sole_waiter, _, refused) = &*words;
        assert_eq!(
            refused.load(Ordering::Acquire),
            1 + usize::from(occupied),
            "whoever came to wait is refused, once"
        );
        assert_eq!(sole_waiter.waiter(), 0, "nobody waits in the place");
        assert!(consumer.lock().unwrap().peek_from(I).is_none());
        assert_eq!(status.load().queued(), 0, "no rank is left marked");
        assert!(park_state.is_closed() && !park_state.is_asleep());
    });
}

#[test]
fn loom_a_pool_that_closes_as_an_acquire_writes_itself_in_refuses_it() {
    a_pool_closes_as_an_acquire_comes_to_wait(false, false);
}

#[test]
fn loom_a_pool_that_closes_as_an_acquire_rests_on_a_mark_refuses_it() {
    a_pool_closes_as_an_acquire_comes_to_wait(true, false);
}

#[test]
fn loom_a_pool_that_closes_as_an_acquire_marks_its_rank_refuses_it() {
    a_pool_closes_as_an_acquire_comes_to_wait(false, true);
}

/// The words a sole waiter, a give-back and the scheduler move between them, for a pool
/// of one slot that is held, and one request that wants a permit.
struct Words {
    status: AtomicPoolStatus,
    sole_waiter: SoleWaiter,
    park_state: crate::queue::AtomicParkState,
    published: PublishedPolicy,
    /// The waiter's grant word, and where its waker goes. Nobody polls the waiter here.
    grant: AtomicGrant,
    waker: UniqueWaker,
    /// How often the waiter's request was finished.
    finished: AtomicUsize,
}

/// The waiter's request, by its word in the sole waiter's place: request five,
/// weighing one, interactive, on the ninth claim of its index.
const WAITER: u64 = 5 | 1 << 16 | 2 << 32 | 9 << 48;

/// What a give-back did with the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gave {
    /// Handed it on to the waiter, who was there to have it.
    On,
    /// Gave it back to the pool, and notified the scheduler if it owed a notification: `woke`
    /// if that notification found the scheduler parked.
    Back { woke: bool },
}

/// How an acquire came out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Acquired {
    /// It took a slot itself: the fast path, or room that came as it wrote itself in.
    Took,
    /// It waits in the sole waiter's place, or was claimed from it.
    SoleWaiter,
    /// It was pushed for the scheduler, and its push notified the scheduler: `woke` as above.
    Queued { woke: bool },
}

impl Words {
    fn new() -> Arc<Words> {
        assert_eq!(WAITER, SoleWaiter::word(5, I, 1, 9));
        let grant = AtomicGrant::new();
        grant.reset(true);
        grant.want_slot();
        Arc::new(Words {
            status: AtomicPoolStatus::new(PoolStatus::new(1).taken(1)),
            sole_waiter: SoleWaiter::new(),
            park_state: crate::queue::AtomicParkState::new(),
            published: PublishedPolicy::new([Limit::slots(1); 4], |_| true),
            grant,
            waker: UniqueWaker::new(),
            finished: AtomicUsize::new(0),
        })
    }

    /// As `give_back` does: on to the waiter if it may, and otherwise back to the pool,
    /// with a notification if one is owed.
    fn give_back(&self) -> Gave {
        let waiter = self.sole_waiter.waiter();
        if waiter != 0
            && claim_for(
                &self.sole_waiter,
                &self.status,
                &self.park_state,
                &self.published,
                1,
                waiter,
            )
        {
            if self.grant.hand(&self.waker, 1) {
                return Gave::On;
            }
            // It gave up as it was claimed: finished here, and the slot goes back.
            self.finished.fetch_add(1, Ordering::AcqRel);
        }
        let mut prior = self.status.release(1);
        if !owed_by(&self.sole_waiter, &self.published, prior, 1) {
            return Gave::Back { woke: false };
        }
        // As `settle_owed` does.
        for _ in 0..CROSSINGS {
            if wanted(prior, 1, &self.published) {
                break;
            }
            let waiter = self.sole_waiter.waiter();
            if waiter == 0 {
                return Gave::Back { woke: false };
            }
            prior = match take_for(
                &self.sole_waiter,
                &self.status,
                &self.park_state,
                &self.published,
                waiter,
                || Some(1),
                |_| {},
            ) {
                Taken::For(_) => {
                    if self.grant.hand(&self.waker, 1) {
                        return Gave::On;
                    }
                    self.finished.fetch_add(1, Ordering::AcqRel);
                    self.status.release(1)
                }
                Taken::Back(prior) => prior,
                Taken::Not => break,
            };
        }
        Gave::Back {
            woke: self.park_state.notify(),
        }
    }

    /// As `acquire` does for a request that may wait as the sole waiter: the fast path, and
    /// with no room the sole waiter's place, or a push, which notifies the scheduler.
    fn acquire(&self) -> Acquired {
        let limit = self.published.limit(I);
        let Err(undone) = self.status.take_fast(I, 1, limit) else {
            return Acquired::Took;
        };
        if owed_by(&self.sole_waiter, &self.published, undone, 1) || self.status.load().awaited() {
            return self.queue(undone);
        }
        for _ in 0..CROSSINGS {
            match settle(&self.sole_waiter, &self.status, &self.published, WAITER, 0) {
                Settled::SoleWaiter => return Acquired::SoleWaiter,
                Settled::Room => match self.status.take_fast(I, 1, limit) {
                    Ok(_) => return Acquired::Took,
                    Err(undone) if owed_by(&self.sole_waiter, &self.published, undone, 1) => {
                        break;
                    }
                    Err(_) => {}
                },
                Settled::Queue => break,
            }
        }
        self.queue(undone)
    }

    /// As `Shared::push_acquire` does for an acquire that owes a notification, with no ring
    /// here to push to: the rank marked, if the word that refused the take showed none, and
    /// then the notification.
    fn queue(&self, undone: PoolStatus) -> Acquired {
        if unmarked(undone, I) {
            self.status.queue(queued_bit(I));
        }
        Acquired::Queued {
            woke: self.park_state.notify(),
        }
    }

    /// Does the waiter hold the slot: taken by itself, handed on, or granted?
    fn has(&self, acquired: Acquired) -> bool {
        acquired == Acquired::Took || self.grant.taken(5).is_some()
    }
}

/// A slot is given back as an acquire that found no room writes itself in to wait as the sole
/// waiter. The slot is handed on to it; or the release came first and is in the word its look
/// returns, and it takes the slot itself; or it came after, finds the waiter, and notifies the
/// scheduler. Never a sole waiter beside a free slot with nobody told, which a look by a load
/// would leave, and never the slot twice.
#[test]
fn loom_a_slot_given_back_as_an_acquire_writes_itself_in_is_never_stranded() {
    loom::model(|| {
        let words = Words::new();
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || words.give_back())
        };
        let acquired = words.acquire();
        let gave = holder.join().unwrap();
        let busy = words.status.load().busy();
        match (gave, acquired) {
            (Gave::On, Acquired::SoleWaiter) => {
                assert_eq!(words.grant.taken(5), Some(Granted::Slot(1)));
                assert_eq!(busy, 1, "handed on with its count");
                assert_eq!(words.sole_waiter.waiter(), 0);
            }
            (Gave::On, acquired) => panic!("handed on to an acquire that {acquired:?}"),
            (Gave::Back { .. }, Acquired::Took) => {
                assert_eq!(busy, 1);
                assert_eq!(words.sole_waiter.waiter(), 0, "taken back out");
            }
            (Gave::Back { .. }, Acquired::Queued { .. }) => {
                assert_eq!(busy, 0);
                assert_eq!(words.sole_waiter.waiter(), 0, "taken back out, or never in");
                assert!(
                    words.park_state.is_notified(),
                    "its push notified the scheduler"
                );
            }
            (Gave::Back { .. }, Acquired::SoleWaiter) => {
                assert_eq!(busy, 0);
                assert_eq!(words.sole_waiter.waiter(), WAITER);
                assert!(
                    words.park_state.is_notified(),
                    "a sole waiter beside a free slot, and nobody told the scheduler"
                );
            }
        }
    });
}

/// The same, with the scheduler ticking at once: it adopts the waiter if it finds one,
/// grants it the slot if the slot is back, and otherwise marks its rank, looks once more
/// and parks. Whoever claims the waiter sees it through: it is handed the slot, or takes
/// it, or is granted it; or the scheduler holds it and a release notifies the scheduler for it;
/// or the scheduler is told of it and does not sleep. Never asleep beside a waiter and a
/// free slot.
///
/// Bounded at seven preemptions. Three threads, and since the line an acquire may cross the
/// sole waiter's place more than once and looks before it takes: unbounded, this model ran
/// for over 70 minutes of one core without an end, where it took six before the line. One
/// second at three preemptions, 41 at five, 145 at six, 430 at seven.
#[test]
fn loom_a_waiter_of_one_a_give_back_and_a_tick_strand_nobody() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = model.preemption_bound.or(Some(7));
    model.check(|| {
        let words = Words::new();
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || words.give_back())
        };
        let scheduler = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                let limit = Limit::slots(1);
                words.park_state.begin_tick();
                let waiter = words.sole_waiter.waiter();
                if waiter == 0 || !words.sole_waiter.claim(waiter) {
                    return (false, words.park_state.park());
                }
                let mut took = words.status.take(I, 1, limit).is_ok();
                if !took {
                    words.status.queue(queued_bit(I));
                    took = words.status.take(I, 1, limit).is_ok();
                    if !took && words.status.load().admits(I, limit) {
                        words.park_state.notify();
                    }
                }
                if took {
                    assert!(
                        words.grant.grant_bare(&words.waker, &dispatch()),
                        "its caller is there"
                    );
                }
                (true, !took && words.park_state.park())
            })
        };
        let acquired = words.acquire();
        let gave = holder.join().unwrap();
        let (adopted, parked) = scheduler.join().unwrap();
        let busy = words.status.load().busy();
        let woke = matches!(gave, Gave::Back { woke: true })
            || matches!(acquired, Acquired::Queued { woke: true });
        if words.has(acquired) {
            assert_eq!(busy, 1, "the one slot, once");
            assert_eq!(words.sole_waiter.waiter(), 0);
        } else {
            assert_eq!(busy, 0);
            assert_ne!(gave, Gave::On);
            // A push is the notification's to deliver. A sole waiter, or one the scheduler
            // adopted and could find no slot for, must not be slept beside.
            if !matches!(acquired, Acquired::Queued { .. }) {
                assert!(
                    !parked || woke,
                    "the scheduler sleeps beside a free slot and a waiter: adopted \
                         {adopted}, {gave:?}"
                );
            }
        }
    });
}

/// A submission finds no room, marks its rank and does not notify the scheduler, as the slot is
/// given back and the scheduler ticks. The request is sent off by that tick; or somebody
/// notified the scheduler, and it is awake or woken to tick again. Never the scheduler asleep
/// beside a request nobody notified it for and a slot it could have.
#[test]
fn loom_a_request_that_marks_its_rank_and_does_not_notify_is_not_slept_beside() {
    loom::model(|| {
        let words = Words::new();
        let (queue, mut consumer) = crate::queue::Queue::new(2);
        let limit = Limit::slots(1);
        // The scheduler sleeps, as it does when a request comes that may wait unseen.
        assert!(words.park_state.park());
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                let prior = words.status.release(1);
                wanted(prior, 1, &words.published) && words.park_state.notify()
            })
        };
        let scheduler = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                // A tick, in the order `Scheduler::tick` has: the rings, then the marks.
                words.park_state.begin_tick();
                let popped = consumer.pop_from(I).is_some();
                let mut queued = words.status.load().queued();
                let mut sent = false;
                if popped {
                    sent = words.status.take(I, 1, limit).is_ok();
                    if !sent {
                        // A group left waiting: its rank marked, and one more look.
                        words.status.queue(queued_bit(I));
                        queued |= queued_bit(I);
                        sent = words.status.take(I, 1, limit).is_ok();
                    }
                }
                let blocked = if popped && !sent { queued_bit(I) } else { 0 };
                let stale = queued & !blocked;
                if stale != 0
                    && unmark(&words.status, stale, |priority| {
                        consumer.peek_from(priority).is_some()
                    })
                {
                    words.park_state.notify();
                }
                (sent, words.park_state.park())
            })
        };
        let entry = crate::queue::Entry {
            index: 5,
            generation: 9,
        };
        let inbox = Inbox {
            queue: &queue,
            park_state: &words.park_state,
            status: &words.status,
        };
        let quiet = push_quietly(inbox, I, entry, limit, |_| true, || false);
        let mut woke = !quiet && words.park_state.notify();
        woke |= holder.join().unwrap();
        let (sent, parked) = scheduler.join().unwrap();
        if !sent {
            assert_eq!(words.status.load().busy(), 0, "the slot went back");
            assert!(
                !parked || woke,
                "asleep beside a free slot and a request nobody notified it for: quiet {quiet}"
            );
        }
    });
}

/// A critical acquire finds no room and queues, marking its rank, as the slot is given back
/// and the scheduler's pass, which has not attached it, takes for an interactive group it
/// holds. If the acquire had queued before the slot went back, the take does not keep the
/// slot: it finds the mark in the word it took by, and the acquire in its ring.
#[test]
fn loom_a_slot_given_back_is_not_kept_past_a_more_urgent_acquire_that_queued_before_it() {
    const C: Priority = Priority::Critical;
    loom::model(|| {
        let words = Words::new();
        let (queue, consumer) = crate::queue::Queue::new(2);
        let queue = Arc::new(queue);
        let queued = Arc::new(AtomicUsize::new(0));
        let limit = Limit::slots(1);
        let acquirer = {
            let (words, queue, queued) =
                (Arc::clone(&words), Arc::clone(&queue), Arc::clone(&queued));
            thread::spawn(move || {
                let Err(undone) = words.status.take_fast(C, 1, limit) else {
                    return;
                };
                let inbox = Inbox {
                    queue: &queue,
                    park_state: &words.park_state,
                    status: &words.status,
                };
                let entry = crate::queue::Entry {
                    index: 5,
                    generation: 9,
                };
                push_marked(inbox, C, entry, unmarked(undone, C), || false);
                queued.store(1, Ordering::Release);
                words.park_state.notify();
            })
        };
        let holder = {
            let (words, queued) = (Arc::clone(&words), Arc::clone(&queued));
            thread::spawn(move || {
                let was_queued = queued.load(Ordering::Acquire) != 0;
                let prior = words.status.release(1);
                if wanted(prior, 1, &words.published) {
                    words.park_state.notify();
                }
                was_queued
            })
        };
        // The pass, as `Scheduler::attempt` takes: no rank left waiting before this one.
        let kept = match words.status.take(I, 1, limit) {
            Ok(prior)
                if prior.queued() & !queued_bit(I) != 0
                    && owed_ahead(
                        prior,
                        I,
                        0,
                        |_| limit,
                        |ahead| consumer.peek_from(ahead).is_some(),
                    ) =>
            {
                words.status.release(1);
                false
            }
            Ok(_) => true,
            Err(_) => false,
        };
        acquirer.join().unwrap();
        let was_queued = holder.join().unwrap();
        assert!(
            !(kept && was_queued),
            "a slot kept past a critical acquire that had queued before it went back"
        );
    });
}

/// An acquire finds no room and queues, marking its rank, as the slot is given back and
/// another acquire comes at the same priority. If the first had queued before the slot
/// went back, the one that comes after takes no slot: the mark is in the word its take
/// moves.
#[test]
fn loom_an_acquire_that_queued_before_a_slot_went_back_is_not_passed_on_the_fast_path() {
    loom::model(|| {
        let words = Words::new();
        let (queue, _consumer) = crate::queue::Queue::new(2);
        let queue = Arc::new(queue);
        let queued = Arc::new(AtomicUsize::new(0));
        let limit = Limit::slots(1);
        let first = {
            let (words, queue, queued) =
                (Arc::clone(&words), Arc::clone(&queue), Arc::clone(&queued));
            thread::spawn(move || {
                let Err(undone) = words.status.take_fast(I, 1, limit) else {
                    return;
                };
                let inbox = Inbox {
                    queue: &queue,
                    park_state: &words.park_state,
                    status: &words.status,
                };
                let entry = crate::queue::Entry {
                    index: 5,
                    generation: 9,
                };
                push_marked(inbox, I, entry, unmarked(undone, I), || false);
                queued.store(1, Ordering::Release);
            })
        };
        let holder = {
            let (words, queued) = (Arc::clone(&words), Arc::clone(&queued));
            thread::spawn(move || {
                let was_queued = queued.load(Ordering::Acquire) != 0;
                words.status.release(1);
                was_queued
            })
        };
        let passed = words.status.take_fast(I, 1, limit).is_ok();
        first.join().unwrap();
        let was_queued = holder.join().unwrap();
        assert!(
            !(passed && was_queued),
            "a slot taken past an acquire that had queued before it went back"
        );
    });
}

/// An acquire queues and marks its rank as the scheduler, which holds nothing at that rank,
/// reads the marks and clears what it finds there. A mark it cleared was put there after a
/// push, so its look at the rank's ring finds the entry, and it ticks again: the order
/// `push_marked` keeps.
#[test]
fn loom_a_mark_the_scheduler_clears_was_put_there_after_a_push_its_look_finds() {
    loom::model(|| {
        let words = Words::new();
        let (queue, consumer) = crate::queue::Queue::new(2);
        let acquirer = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                let inbox = Inbox {
                    queue: &queue,
                    park_state: &words.park_state,
                    status: &words.status,
                };
                let entry = crate::queue::Entry {
                    index: 5,
                    generation: 9,
                };
                push_marked(inbox, I, entry, true, || false);
            })
        };
        // The end of a pass that left nothing waiting: the marks it read, cleared.
        let stale = words.status.load().queued();
        let again = stale != 0
            && unmark(&words.status, stale, |priority| {
                consumer.peek_from(priority).is_some()
            });
        acquirer.join().unwrap();
        assert!(
            stale == 0 || again,
            "a mark cleared, and the acquire that put it there not found in its ring"
        );
    });
}

/// An acquire queued and marked its rank, and the scheduler pops it with nothing else to
/// attach, as the slot is given back. The scheduler hands it the slot, or leaves it in the
/// sole waiter's place, its own mark no bar, and then clears the mark and parks. The
/// acquire has the slot, from the scheduler or from the give-back; or the slot is in the
/// pool, and the scheduler was woken for it or does not sleep.
#[test]
fn loom_an_acquire_left_in_the_place_under_its_own_mark_is_not_slept_beside() {
    left_in_the_place_under(0);
}

/// The same with a second rank marked: the scheduler's, for a group it sent off as it
/// popped the acquire (`Scheduler::serve_one_ahead`), with nothing waiting at it any more.
/// That mark is no bar either, and is cleared with the acquire's own as the pass ends.
#[test]
fn loom_an_acquire_left_in_the_place_under_a_mark_held_for_nothing_is_not_slept_beside() {
    left_in_the_place_under(queued_bit(Priority::Critical));
}

/// The scheduler pops a queued acquire, its rank marked, with nothing else to attach, as
/// the slot is given back; `served` is what else stands marked, for nothing that waits.
fn left_in_the_place_under(served: u8) {
    loom::model(move || {
        let words = Words::new();
        // Queued, and marked: the scheduler's to pop.
        words.status.queue(queued_bit(I) | served);
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || words.give_back())
        };
        let limit = Limit::slots(1);
        words.park_state.begin_tick();
        // As `Scheduler::settle_sole` does: a take, and the place if there is no room.
        let (mut handed, mut placed) = (false, false);
        for _ in 0..2 {
            if words.status.take(I, 1, limit).is_ok() {
                assert!(words.grant.hand(&words.waker, 1), "its caller is there");
                handed = true;
                break;
            }
            let own = queued_bit(I) | served;
            match settle(
                &words.sole_waiter,
                &words.status,
                &words.published,
                WAITER,
                own,
            ) {
                Settled::SoleWaiter => {
                    placed = true;
                    break;
                }
                Settled::Room => {}
                Settled::Queue => break,
            }
        }
        // The pass. Attached after all, the acquire waits in a group, its rank marked, and
        // is looked for once more. Otherwise nothing waits at the rank: the mark is cleared.
        let mut granted = false;
        if !handed && !placed {
            granted = words.status.take(I, 1, limit).is_ok();
            if granted {
                assert!(
                    words.grant.grant_bare(&words.waker, &dispatch()),
                    "its caller is there"
                );
            } else if words.status.load().admits(I, limit) {
                words.park_state.notify();
            }
        } else if unmark(&words.status, queued_bit(I) | served, |_| false) {
            words.park_state.notify();
        }
        let parked = words.park_state.park();
        let gave = holder.join().unwrap();
        let busy = words.status.load().busy();
        if handed || granted || gave == Gave::On {
            assert_eq!(busy, 1, "the one slot, once");
            assert_eq!(words.sole_waiter.waiter(), 0);
        } else {
            assert_eq!(busy, 0);
            assert!(
                !parked || matches!(gave, Gave::Back { woke: true }),
                "the scheduler sleeps beside a free slot and a waiter: placed {placed}"
            );
        }
    });
}

/// A request joins an open batch, and does not notify the scheduler, as the scheduler
/// takes the batch's word back and looks at its rings. A request with a place is found
/// by that look; one with none notified the scheduler, which is awake or woken for it.
#[test]
fn loom_a_request_that_joins_an_open_batch_and_does_not_notify_is_found_by_the_tick() {
    use crate::flights::{
        BatchJoin,
        Flights,
    };
    loom::model(|| {
        let words = Words::new();
        let flights = Arc::new(Flights::for_requests(1));
        let (queue, mut consumer) = crate::queue::Queue::new(2);
        let limit = Limit::slots(1);
        assert!(words.park_state.park());
        flights.reserve(7);
        assert!(flights.open_batch(7, I.index() as u8, 3, 2));
        let scheduler = {
            let (words, flights) = (Arc::clone(&words), Arc::clone(&flights));
            thread::spawn(move || {
                // A tick, in the order `Scheduler::tick` has.
                words.park_state.begin_tick();
                flights.close_batch(7);
                let popped = consumer.pop_from(I).is_some();
                (popped, words.park_state.park())
            })
        };
        let entry = crate::queue::Entry {
            index: 5,
            generation: 9,
        };
        let inbox = Inbox {
            queue: &queue,
            park_state: &words.park_state,
            status: &words.status,
        };
        let quiet = push_quietly(
            inbox,
            I,
            entry,
            limit,
            |_| false,
            || flights.join_batch(7, I.index() as u8, 3) == BatchJoin::Joined,
        );
        let woke = !quiet && words.park_state.notify();
        let (popped, parked) = scheduler.join().unwrap();
        if quiet {
            assert!(popped, "it took a place, and the tick did not find it");
        } else {
            assert!(
                popped || !parked || woke,
                "it notified the scheduler, and nobody heard"
            );
        }
    });
}

/// The scheduler moves a flight up, for a more urgent request it has joined to it, as
/// the flight's leader comes to rest in the sole waiter's place. The tick that moved it up
/// looks in the place afterwards, and the leader looks at its flight's word once it is
/// in the place: one of the two sees the other. So a leader left there under a flight
/// that waits at a higher priority than its own has notified the scheduler for a tick to
/// attach it.
#[test]
fn loom_a_flight_moved_up_as_its_leader_comes_to_rest_is_found_or_notified_for() {
    loom::model(|| {
        let words = Words::new();
        let flights = Arc::new(crate::flights::Flights::for_requests(1));
        assert!(flights.claim(7, 5).is_ok());
        flights.wait(7, I.index() as u8);
        let scheduler = {
            let (words, flights) = (Arc::clone(&words), Arc::clone(&flights));
            thread::spawn(move || {
                let seen = flights.reserve(7);
                let raised = flights.raise(7, seen, Priority::Critical.index() as u8);
                flights.unreserve(7);
                let waiter = words.sole_waiter.waiter();
                (raised, waiter != 0 && words.sole_waiter.claim(waiter))
            })
        };
        // The leader, as `wait_alone_or_finish` has it.
        let rested = settle(
            &words.sole_waiter,
            &words.status,
            &words.published,
            WAITER,
            0,
        ) == Settled::SoleWaiter;
        let notified = rested && moved_up(&flights, 7, I);
        let (raised, found) = scheduler.join().unwrap();
        assert!(raised, "nothing else moves the word");
        assert!(rested, "one slot, and it is held");
        assert!(
            found || notified,
            "it rests as the sole waiter under a flight moved up, and nobody will attach it"
        );
    });
}

/// An acquire that waits as the sole waiter gives up as a slot is given back. Its request is
/// finished once: by its own caller, if it took itself back out or found the slot handed to it,
/// and by the give-back, if that claimed it and found it gone. And the slot ends in the
/// pool, whoever had it last.
#[test]
fn loom_a_waiter_of_one_that_gives_up_is_finished_once_and_keeps_no_slot() {
    loom::model(|| {
        let words = Words::new();
        assert!(words.sole_waiter.publish(WAITER));
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || words.give_back())
        };
        // As an `Acquire` dropped does.
        if words.sole_waiter.claim(WAITER) {
            words.finished.fetch_add(1, Ordering::AcqRel);
        // SAFETY: the waiter's one caller, which never polled it.
        } else if let Some(granted) = unsafe { words.grant.give_up(&words.waker, 5) } {
            assert_eq!(granted, Granted::Slot(1));
            words.finished.fetch_add(1, Ordering::AcqRel);
            // Its own give-back, with nobody waiting as the sole waiter now.
            words.status.release(1);
        }
        let gave = holder.join().unwrap();
        assert_eq!(words.finished.load(Ordering::Acquire), 1, "{gave:?}");
        assert_eq!(words.status.load().busy(), 0, "{gave:?}");
        assert_eq!(words.sole_waiter.waiter(), 0);
    });
}

/// A caller that finds no room, and no room in the request table to queue with, gives
/// its count back and goes. That count, held for a moment, may be what a waiter writing
/// itself in looked at and took for no room, after the slot's holder had given it back
/// and looked for a waiter in vain. So the undo is a give-back too, and looks: the waiter
/// is told of, or one of the two has the slot.
#[test]
fn loom_an_undo_with_nowhere_to_queue_notifies_for_a_sole_waiter() {
    loom::model(|| {
        let words = Words::new();
        let holder = {
            let words = Arc::clone(&words);
            thread::spawn(move || words.give_back())
        };
        let rejected = {
            let words = Arc::clone(&words);
            thread::spawn(move || {
                let Err(undone) = words.status.take_fast(I, 1, words.published.limit(I)) else {
                    return true;
                };
                // `Full`: no push, so the notification the undo owes is made here.
                if owed_by(&words.sole_waiter, &words.published, undone, 1) {
                    words.park_state.notify();
                }
                false
            })
        };
        let acquired = words.acquire();
        let gave = holder.join().unwrap();
        let other = rejected.join().unwrap();
        let busy = words.status.load().busy();
        assert_eq!(
            busy,
            u16::from(other) + u16::from(words.has(acquired)),
            "{gave:?}, {acquired:?}"
        );
        assert!(busy <= 1, "the one slot, once");
        if acquired == Acquired::SoleWaiter && busy == 0 {
            assert!(
                words.park_state.is_notified(),
                "a sole waiter beside a free slot, and nobody told the scheduler: {gave:?}"
            );
        }
    });
}

/// Two requests pushed, in the order their pushes took a place: a ring, as far as the
/// order of a sole waiter asks. A place taken and not yet written stops the pop, as
/// a ring's does.
struct Pushed {
    places: [AtomicUsize; 2],
    taken: AtomicUsize,
}

/// The request pushed beside the waiter: before it came, or once it was in.
const OTHER: usize = 1;
/// The waiter, however it reaches the scheduler: pushed, or adopted.
const ACQUIRER: usize = 2;

impl Pushed {
    fn new() -> Arc<Pushed> {
        Arc::new(Pushed {
            places: [AtomicUsize::new(0), AtomicUsize::new(0)],
            taken: AtomicUsize::new(0),
        })
    }

    fn push(&self, request: usize) {
        let place = self.taken.fetch_add(1, Ordering::AcqRel);
        self.places[place].store(request, Ordering::Release);
    }

    fn pop(&self, popped: &mut usize) -> Option<usize> {
        let request = self.places.get(*popped)?.load(Ordering::Acquire);
        (request != 0).then(|| {
            *popped += 1;
            request
        })
    }
}

/// The scheduler's side of the order: its ticks, and what waits with it, in the order it
/// would be given slots.
struct Attachments {
    popped: usize,
    order: Vec<usize>,
}

impl Attachments {
    fn new() -> Attachments {
        Attachments {
            popped: 0,
            order: Vec::new(),
        }
    }

    /// As a driver ticks, and once more if something notified the scheduler meanwhile. A tick
    /// looks, attaches what the ring holds, and then takes whoever waits as the sole waiter,
    /// ahead of the rest, as `Scheduler::attach_queued` does. Nothing here is ever given a
    /// slot, so what is attached waits, and its rank is marked before the scheduler sleeps.
    fn tick(&mut self, words: &Words, ring: &Pushed) {
        for _ in 0..2 {
            words.park_state.begin_tick();
            while let Some(request) = ring.pop(&mut self.popped) {
                self.order.push(request);
            }
            if adopt(&words.sole_waiter).is_some() {
                self.order.insert(0, ACQUIRER);
            }
            if !self.order.is_empty() {
                words.status.queue(queued_bit(I));
            }
            if words.park_state.park() {
                return;
            }
        }
    }

    fn attached(&self, request: usize) -> Option<usize> {
        self.order.iter().position(|&attached| attached == request)
    }
}

impl Words {
    /// As `wait_as_sole_waiter` does for an acquire that found no room: into the sole waiter's
    /// place if no rank is marked and the scheduler sleeps with no notification, and
    /// otherwise a push, which notifies the scheduler.
    fn wait(&self, ring: &Pushed) -> Settled {
        let settled = if !self.status.load().awaited() && self.park_state.is_asleep() {
            settle(&self.sole_waiter, &self.status, &self.published, WAITER, 0)
        } else {
            Settled::Queue
        };
        if settled != Settled::SoleWaiter {
            ring.push(ACQUIRER);
            self.park_state.notify();
        }
        settled
    }
}

/// A request is pushed and the scheduler notified for it, and then an acquire comes that finds
/// no room, while the scheduler ticks. The acquire is never put ahead of the request: the
/// scheduler puts a sole waiter at the front, and the acquire can be one only once the
/// scheduler sleeps again, by when the request is attached and its rank marked, which sends the
/// acquire to the ring behind it. With the scheduler asleep at first, and awake.
#[test]
fn loom_what_was_pushed_before_an_acquire_came_is_attached_ahead_of_it() {
    for asleep in [false, true] {
        loom::model(move || {
            let words = Words::new();
            let ring = Pushed::new();
            if asleep {
                assert!(words.park_state.park());
            }
            ring.push(OTHER);
            words.park_state.notify();
            let waiter = {
                let (words, ring) = (Arc::clone(&words), Arc::clone(&ring));
                thread::spawn(move || words.wait(&ring))
            };
            let mut attachments = Attachments::new();
            attachments.tick(&words, &ring);
            let settled = waiter.join().unwrap();
            // The tick its push notified the scheduler for, if it was pushed.
            attachments.tick(&words, &ring);
            let other = attachments
                .attached(OTHER)
                .expect("pushed before any tick looked");
            match attachments.attached(ACQUIRER) {
                Some(waiter) => assert!(
                    other < waiter,
                    "attached ahead of what was pushed before it came: {settled:?}"
                ),
                None => assert_eq!(settled, Settled::SoleWaiter, "pushed, and never popped"),
            }
        });
    }
}

/// An acquire comes while the scheduler sleeps, and once its call is over a request is
/// pushed; and the scheduler ticks at a moment of its own, as a deadline would make
/// it. The request is never ahead of the acquire: the tick that pops it takes the waiter
/// too, once its ring is empty, and puts the waiter in front.
#[test]
fn loom_what_is_pushed_once_an_acquire_waits_as_the_sole_waiter_is_attached_behind_it() {
    loom::model(|| {
        let words = Words::new();
        let ring = Pushed::new();
        assert!(words.park_state.park());
        let came = Arc::new(loom::sync::atomic::AtomicBool::new(false));
        let waiter = {
            let (words, ring, came) = (Arc::clone(&words), Arc::clone(&ring), Arc::clone(&came));
            thread::spawn(move || {
                let settled = words.wait(&ring);
                came.store(true, Ordering::Release);
                settled
            })
        };
        let later = {
            let (words, ring) = (Arc::clone(&words), Arc::clone(&ring));
            thread::spawn(move || {
                // Only once the acquire's call is over: otherwise the two came together,
                // and either order is theirs.
                let after = came.load(Ordering::Acquire);
                if after {
                    ring.push(OTHER);
                    words.park_state.notify();
                }
                after
            })
        };
        let mut attachments = Attachments::new();
        attachments.tick(&words, &ring);
        let settled = waiter.join().unwrap();
        let after = later.join().unwrap();
        // The tick the push notified the scheduler for.
        attachments.tick(&words, &ring);
        if let Some(other) = attachments.attached(OTHER) {
            assert!(after);
            let waiter = attachments.attached(ACQUIRER);
            assert!(
                waiter.is_some_and(|waiter| waiter < other),
                "what came after the acquire is attached ahead of it: {settled:?}, {:?}",
                attachments.order
            );
        }
    });
}

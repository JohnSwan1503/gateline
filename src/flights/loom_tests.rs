use loom::{
    sync::Arc,
    thread,
};

use super::*;

/// What a caller does with a key's slot, less everything but the words: lead if it is
/// free, join if a flight is there. `Some(true)` if it leads, `Some(false)` if it joined,
/// `None` if it must go to the scheduler. A leader here has left at once, at moment 1,
/// and any moment is in time.
fn enter(flights: &Flights, me: u16, link: &AtomicU64) -> Option<bool> {
    match come(flights, me, 0, link, true, 2) {
        Came::Led => {
            flights.stamp(7, 1);
            Some(true)
        }
        Came::Joined(..) => Some(false),
        Came::Sent => None,
    }
}

/// How a caller fared at a key's slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Came {
    /// It claimed the slot.
    Led,
    /// It joined, from this word, and if the flight had left, going by this moment.
    Joined(FlightView, Option<u64>),
    /// To the scheduler.
    Sent,
}

/// `acquire::enter_flight_by`, less everything but the words: a caller of priority `rank`
/// comes for key 7, to lead if `leads` and the slot is free, or to join the flight there if
/// the flight admits it, looking at the slot `tries` times after its first look.
fn come(flights: &Flights, me: u16, rank: u8, link: &AtomicU64, leads: bool, tries: usize) -> Came {
    let mut seen = if leads {
        match flights.claim(7, me) {
            Ok(_) => return Came::Led,
            Err(seen) => seen,
        }
    } else {
        flights.look(7)
    };
    for _ in 0..tries {
        if seen.free() {
            if !leads {
                return Came::Sent;
            }
            match flights.claim(7, me) {
                Ok(_) => return Came::Led,
                Err(now) => seen = now,
            }
            continue;
        }
        if !seen.open() {
            return Came::Sent;
        }
        let mut by = None;
        match flights.admits(7, seen, rank, |left| {
            by = Some(left);
            true
        }) {
            Admits::Join => {}
            Admits::Look => {
                seen = flights.look(7);
                continue;
            }
            Admits::No => return Came::Sent,
        }
        link.store(u64::from(seen.top()), Ordering::Release);
        match flights.join(7, seen, me) {
            Ok(()) => return Came::Joined(seen, by),
            Err(now) => seen = now,
        }
    }
    Came::Sent
}

/// The requests on the list `top` heads, through `links`, by request.
fn listed(mut top: u16, links: &[AtomicU64]) -> Vec<u16> {
    let mut list = Vec::new();
    while top != 0 {
        list.push(top);
        top = links[usize::from(top)].load(Ordering::Acquire) as u16;
    }
    list
}

/// Two callers come for a key as its leader ends the flight: each is on the list the end
/// returns exactly if its join took, and one that was not goes on to lead, to join the
/// other, or to the scheduler. Nobody is on a list nobody will serve, and nobody is
/// served twice.
#[test]
fn loom_a_joiner_is_on_the_list_its_flights_end_returns_or_on_none() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        flights.stamp(7, 1);
        let callers: Vec<_> = [4, 5]
            .into_iter()
            .map(|me| {
                let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
                thread::spawn(move || enter(&flights, me, &links[usize::from(me)]))
            })
            .collect();
        let served = listed(flights.end(7), &links);
        let fared: Vec<_> = callers
            .into_iter()
            .map(|caller| caller.join().unwrap())
            .collect();
        // Whoever leads now ends its own flight, and serves whoever joined it.
        let (leader, _, reserved) = flights.load(7);
        assert_eq!(reserved, 0);
        let after = match leader {
            0 => Vec::new(),
            _ => listed(flights.end(7), &links),
        };
        for (me, fared) in [4, 5].into_iter().zip(fared) {
            let first = served.contains(&me);
            let second = after.contains(&me);
            match fared {
                Some(true) => {
                    assert_eq!(leader, me, "it leads the flight that stands");
                    assert!(!first && !second, "a leader is on no list");
                }
                Some(false) => assert!(first != second, "joined, and served once: {me}"),
                None => assert!(!first && !second, "sent on, and on a list: {me}"),
            }
        }
    });
}

/// A caller comes for a key while the scheduler reserves it and a flight for it ends. The
/// caller leads or joins only a word with nothing reserved: so it leads the next flight only
/// if the first ended before the reservation, joins only what the reservation's word then
/// shows, and is otherwise sent to the scheduler. And the scheduler's own join, from the word
/// its reservation returned, takes exactly if the flight that word shows had not ended: it is
/// on that flight's list, and on no other.
#[test]
fn loom_a_reservation_stops_callers_and_the_scheduler_joins_what_is_still_in_flight() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        flights.stamp(7, 1);
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || enter(&flights, 4, &links[4]))
        };
        let scheduler = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || {
                let seen = flights.reserve(7);
                let joined = seen.has_flight() && {
                    links[5].store(u64::from(seen.top()), Ordering::Release);
                    flights.join(7, seen, 5).is_ok()
                };
                (seen, joined)
            })
        };
        let first = listed(flights.end(7), &links);
        let fared = caller.join().unwrap();
        let (seen, joined) = scheduler.join().unwrap();
        // A caller that leads the next flight ends it in turn.
        let second = match fared {
            Some(true) => listed(flights.end(7), &links),
            _ => Vec::new(),
        };
        assert_eq!(
            (first.contains(&5), second.contains(&5)),
            (joined && seen.leader() == 3, joined && seen.leader() == 4),
            "joined {joined} under {seen:?}: on that flight's list, and on no other"
        );
        match fared {
            // From a word of zero: the first flight was over, and nothing was reserved yet.
            Some(true) => assert!(seen.leader() == 4 && !first.contains(&4)),
            Some(false) => {
                assert!(
                    first.contains(&4),
                    "joined the first flight, so served by it"
                );
                // Before the reservation: the reservation's word shows it, if it shows that
                // flight.
                assert!(seen.leader() != 3 || listed(seen.top(), &links).contains(&4));
            }
            None => assert!(!first.contains(&4), "sent on, and on a list"),
        }
        assert_eq!(
            flights.load(7),
            (0, 0, 1),
            "the reservation is all that is left"
        );
    });
}

/// The scheduler gives a slot it alone reserves to a request it is attaching, while a caller
/// comes for the key: the caller never leads beside it, and joins the flight exactly
/// when its swap finds that leader.
#[test]
fn loom_a_slot_the_scheduler_gives_away_has_one_leader() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || enter(&flights, 4, &links[4]))
        };
        let seen = flights.reserve(7);
        // To a leader that waits where the caller's priority may join it.
        let ceded = seen.leader() == 0 && flights.yield_to(7, 3, 2);
        if !ceded {
            flights.unreserve(7);
        }
        let fared = caller.join().unwrap();
        let (leader, top, reserved) = flights.load(7);
        assert_eq!(reserved, 0);
        match fared {
            // It led before the reservation, or after the scheduler let go.
            Some(true) => assert!(!ceded && (leader, top) == (4, 0)),
            Some(false) => assert!(ceded && (leader, top) == (3, 4)),
            None => assert!(leader == 3 || leader == 0),
        }
    });
}

/// A flight is lost with a caller coming for its key: the leader reserves the key in the
/// scheduler's name before it closes the list, so the caller never leads a flight of its
/// own in between, and is on the list handed over exactly if its join took.
#[test]
fn loom_a_lost_flights_key_is_reserved_before_its_slot_is_freed() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        flights.stamp(7, 1);
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || enter(&flights, 4, &links[4]))
        };
        let handed = listed(flights.lose(7), &links);
        match caller.join().unwrap() {
            Some(true) => unreachable!("led a flight beside one the scheduler is owed"),
            Some(false) => assert_eq!(handed, [4], "joined, so handed over"),
            None => assert!(handed.is_empty(), "sent on, and handed over"),
        }
        assert_eq!(
            flights.load(7),
            (0, 0, 1),
            "the scheduler's, under the reservation"
        );
    });
}

/// A caller comes for a key while one flight for it ends and the next is claimed, waits
/// for a slot, and leaves. Whatever the caller joins, it was admitted by that flight:
/// by the priority the flight waited at, read in the word its swap was from, or by the
/// moment that flight left, and never by the moment of the flight before, nor in the
/// instructions between a claim and the leader's learning whether it must wait.
///
/// The caller is more urgent than the second flight's leader, so it must not join that
/// flight while it waits: a caller that could would be queued behind work less urgent
/// than itself with nobody told.
#[test]
fn loom_a_joiner_is_admitted_by_the_flight_its_swap_puts_it_on() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        flights.stamp(7, 5);
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || come(&flights, 5, 3, &links[5], false, 3))
        };
        let first = listed(flights.end(7), &links);
        // The next flight: its leader finds no room and waits, interactive, and then
        // the scheduler hands it a slot.
        assert!(flights.claim(7, 4).is_ok());
        flights.wait(7, 2);
        flights.start(7, 9);
        let second = listed(flights.end(7), &links);
        match caller.join().unwrap() {
            Came::Led => unreachable!("it may not lead"),
            Came::Joined(seen, by) => {
                assert_eq!(seen.waits(), 0, "more urgent than the flight that waited");
                let (list, left) = match seen.leader() {
                    3 => (&first, 5),
                    _ => (&second, 9),
                };
                assert_eq!(by, Some(left), "by the moment of the flight it joined");
                assert_eq!(list, &[5], "and on that flight's list");
            }
            Came::Sent => assert!(first.is_empty() && second.is_empty()),
        }
    });
}

/// A caller no more urgent than a flight that waits joins it by the word alone, as the
/// scheduler hands the flight its slot: on the list its end returns exactly if its swap
/// took, whichever side of the hand-over the swap fell.
#[test]
fn loom_a_flight_that_waits_is_joined_by_its_word_as_it_leaves() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || come(&flights, 5, 2, &links[5], false, 3))
        };
        flights.wait(7, 2);
        flights.start(7, 9);
        let served = listed(flights.end(7), &links);
        match caller.join().unwrap() {
            Came::Led => unreachable!("it may not lead"),
            Came::Joined(seen, by) => {
                assert_eq!(seen.leader(), 3);
                assert_eq!(
                    by,
                    (seen.waits() == 0).then_some(9),
                    "by its priority while the flight waited, by the moment after"
                );
                assert_eq!(served, [5]);
            }
            Came::Sent => assert!(served.is_empty()),
        }
    });
}

/// The scheduler moves a flight up while whoever gives a slot back sends it off. The
/// flight ends up not waiting, whichever came first, and a caller that comes meanwhile
/// joins it by the word it swapped from: by a priority while that word waited, the one
/// it waited at, and by the moment it left once it had.
#[test]
fn loom_a_flight_moved_up_as_it_leaves_does_not_wait_again() {
    loom::model(|| {
        let flights = Arc::new(Flights::for_requests(1));
        let links: Arc<Vec<AtomicU64>> = Arc::new((0..6).map(|_| AtomicU64::new(0)).collect());
        assert!(flights.claim(7, 3).is_ok());
        flights.wait(7, 2);
        let scheduler = {
            let flights = Arc::clone(&flights);
            thread::spawn(move || {
                let seen = flights.reserve(7);
                let raised = seen.waits() != 0 && flights.raise(7, seen, 3);
                flights.unreserve(7);
                raised
            })
        };
        let caller = {
            let (flights, links) = (Arc::clone(&flights), Arc::clone(&links));
            thread::spawn(move || come(&flights, 5, 3, &links[5], false, 2))
        };
        flights.start(7, 9);
        let raised = scheduler.join().unwrap();
        let came = caller.join().unwrap();
        let seen = flights.look(7);
        assert_eq!(
            (seen.leader(), seen.waits()),
            (3, 0),
            "it left, moved up or not"
        );
        let served = listed(flights.end(7), &links);
        match came {
            Came::Led => unreachable!("it may not lead"),
            Came::Joined(seen, by) => {
                assert_eq!(seen.leader(), 3);
                match seen.waits() {
                    0 => assert_eq!(by, Some(9), "by the moment it left"),
                    waits => {
                        assert!(raised && waits == 3, "by the priority it was moved up to");
                        assert_eq!(by, None);
                    }
                }
                assert_eq!(served, [5]);
            }
            Came::Sent => assert!(served.is_empty()),
        }
    });
}

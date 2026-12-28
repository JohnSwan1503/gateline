use super::*;

#[test]
fn a_batch_is_open_in_a_reserved_slot_until_its_places_are_taken_or_it_is_taken_back() {
    let flights = Flights::for_requests(8);
    assert!(
        !flights.open_batch(7, 2, 3, 2),
        "not in a slot nobody reserved"
    );
    flights.reserve(7);
    assert_eq!(
        flights.join_batch(7, 2, u16::MAX),
        BatchJoin::No,
        "nothing is open"
    );
    assert!(flights.open_batch(7, 2, 3, 2));
    assert!(flights.claim(7, 5).is_err(), "no flight begins there");
    assert!(!flights.yield_to(7, 5, 2), "nor is the slot given away");
    let seen = flights.look(7);
    assert!(seen.batch_open() && !seen.has_flight() && !seen.open() && !seen.free());
    assert_eq!(
        flights.join_batch(7, 3, u16::MAX),
        BatchJoin::No,
        "more urgent"
    );
    assert_eq!(
        flights.join_batch(7, 2, 2),
        BatchJoin::No,
        "asks for fewer in the batch"
    );
    assert_eq!(flights.join_batch(7, 1, 3), BatchJoin::Joined);
    assert_eq!(flights.join_batch(7, 2, u16::MAX), BatchJoin::Last);
    assert_eq!(flights.join_batch(7, 2, u16::MAX), BatchJoin::No, "full");
    flights.close_batch(7);
    assert_eq!(
        flights.load(7),
        (0, 0, 1),
        "the reservation, and nothing else"
    );
    // A batch with no cap takes whoever comes, if they ask for no cap either.
    assert!(flights.open_batch(7, 2, u16::MAX, 0));
    for _ in 0..600 {
        assert_eq!(flights.join_batch(7, 2, u16::MAX), BatchJoin::Joined);
    }
    assert_eq!(
        flights.join_batch(7, 2, 600),
        BatchJoin::No,
        "asks for a cap"
    );
    flights.close_batch(7);
    flights.unreserve(7);
    assert!(flights.look(7).free());
    // Nor beside a flight: another key's, in the slot when this key was reserved.
    assert!(flights.claim(7, 5).is_ok());
    flights.reserve(7);
    assert!(!flights.open_batch(7, 2, 3, 2));
    assert!(!flights.open_batch(7, 2, 300, 2), "nor a cap past a byte");
    flights.unreserve(7);
    assert_eq!(flights.end(7), 0);
}

#[test]
fn a_flight_that_waits_is_moved_up_in_its_word_and_one_that_left_is_not() {
    let flights = Flights::for_requests(8);
    assert!(flights.claim(7, 3).is_ok());
    flights.wait(7, 2);
    let reserved = flights.reserve(7);
    assert!(flights.join(7, reserved, 4).is_ok());
    let joined = reserved.joined(4);
    assert_eq!(joined, flights.look(7), "the word a join leaves");
    assert!(flights.raise(7, joined, 3));
    flights.unreserve(7);
    let seen = flights.look(7);
    assert_eq!((seen.leader(), seen.top(), seen.waits()), (3, 4, 3));
    assert_eq!(
        flights.admits(7, seen, 3, |_| unreachable!("it waits")),
        Admits::Join,
        "whoever is no more urgent than it waits at now joins by the word"
    );
    // It leaves, and the word a reservation read while it waited moves it nowhere.
    let reserved = flights.reserve(7);
    flights.start(7, 9);
    assert!(flights.join(7, reserved, 5).is_err(), "the word moved on");
    flights.unreserve(7);
    assert_eq!(flights.look(7).waits(), 0);
    assert_eq!(flights.end(7), 4);

    // And one that left before it was moved up stays as it left.
    assert!(flights.claim(7, 3).is_ok());
    flights.wait(7, 2);
    let reserved = flights.reserve(7);
    flights.start(7, 11);
    assert!(!flights.raise(7, reserved, 3), "it left first");
    flights.unreserve(7);
    assert_eq!(flights.look(7).waits(), 0, "and does not wait again");
    assert_eq!(flights.end(7), 0);
}

#[test]
fn a_slot_is_led_from_nothing_joined_by_its_key_and_reserved_by_count() {
    let flights = Flights::for_requests(8);
    assert!(flights.look(7).free());
    assert!(flights.claim(7, 3).is_ok());
    let seen = flights.claim(7, 4).expect_err("one flight a slot");
    assert!(seen.open(), "its own key's flight, and nothing reserved");
    assert_eq!((seen.leader(), seen.top()), (3, 0));
    assert!(flights.join(7, seen, 4).is_ok());
    let stale = flights.join(7, seen, 5).expect_err("the word moved on");
    assert_eq!(stale.top(), 4);
    assert!(flights.join(7, stale, 5).is_ok());
    assert_eq!(flights.load(7), (3, 5, 0));
    assert_eq!(flights.end(7), 5, "the list, closed");
    assert_eq!(flights.since(7), CLOSED);
    assert!(flights.look(7).free());
    assert!(
        flights.join(7, stale, 6).is_err(),
        "nothing joins a flight that ended"
    );
}

#[test]
fn a_reservation_stops_callers_and_leaves_the_flight_to_its_leader() {
    let flights = Flights::for_requests(8);
    assert!(flights.claim(7, 3).is_ok());
    let seen = flights.look(7);
    let reserved = flights.reserve(7);
    assert_eq!((reserved.leader(), reserved.reserved()), (3, 1));
    assert!(reserved.has_flight() && !reserved.open());
    assert!(
        flights.join(7, seen, 4).is_err(),
        "reserved: no caller joins"
    );
    assert!(flights.join(7, reserved, 4).is_ok(), "the scheduler may");
    assert_eq!(flights.end(7), 4, "and the leader ends it all the same");
    assert_eq!(flights.load(7), (0, 0, 1));
    assert!(flights.claim(7, 5).is_err(), "reserved: no caller leads");
    assert!(
        flights.yield_to(7, 5, 2),
        "but the scheduler may give the slot away"
    );
    assert_eq!(flights.load(7), (5, 0, 0));
    assert_eq!(flights.look(7).waits(), 2, "to a leader that waits");
    assert_eq!(flights.end(7), 0);
    flights.reserve(7);
    flights.reserve(7);
    assert!(
        !flights.yield_to(7, 6, 2),
        "two keys reserved: not its to give"
    );
    flights.unreserve(7);
    flights.unreserve(7);
    assert!(flights.look(7).free());
}

/// A flight is judged by its word while it waits, and by its moment once it has left;
/// between a claim and either, and from its end on, there is nothing to judge it by.
#[test]
fn a_flight_admits_by_its_priority_while_it_waits_and_by_its_moment_once_it_left() {
    let flights = Flights::for_requests(8);
    let never = |_: u64| -> bool { unreachable!("no moment to ask about") };
    assert!(flights.claim(7, 3).is_ok());
    let claimed = flights.look(7);
    assert_eq!(claimed.waits(), 0);
    assert_eq!(
        flights.admits(7, claimed, 3, never),
        Admits::Look,
        "not yet"
    );
    flights.wait(7, 2);
    assert!(
        flights.join(7, claimed, 4).is_err(),
        "a word from before the wait joins nothing"
    );
    let waiting = flights.look(7);
    assert_eq!((waiting.waits(), waiting.leader()), (2, 3));
    assert!(waiting.open());
    assert_eq!(flights.since(7), CLOSED, "no moment while it waits");
    assert_eq!(flights.admits(7, waiting, 1, never), Admits::Join);
    assert_eq!(flights.admits(7, waiting, 2, never), Admits::Join);
    assert_eq!(
        flights.admits(7, waiting, 3, never),
        Admits::No,
        "more urgent"
    );
    assert!(flights.join(7, waiting, 4).is_ok());
    flights.start(7, 50);
    let left = flights.look(7);
    assert_eq!((left.waits(), left.leader(), left.top()), (0, 3, 4));
    assert_eq!(flights.admits(7, left, 3, |left| left == 50), Admits::Join);
    assert_eq!(flights.admits(7, left, 0, |left| left != 50), Admits::No);
    assert_eq!(flights.end(7), 4);
    assert_eq!(flights.since(7), CLOSED, "closed as it ends");
    // The next flight in the slot is not judged by the moment of the one before.
    assert!(flights.claim(7, 5).is_ok());
    let next = flights.look(7);
    assert_eq!(flights.admits(7, next, 0, never), Admits::Look);
    flights.stamp(7, 90);
    assert_eq!(flights.admits(7, next, 0, |left| left == 90), Admits::Join);
    assert_eq!(flights.end(7), 0);
}

#[test]
fn another_keys_flight_in_the_slot_is_not_joined() {
    let flights = Flights::for_requests(1);
    // Two keys in one slot, by search: the tags tell them apart.
    let (slot, tag) = flights.slot(7);
    let other = (8..)
        .find(|&key| {
            let (there, its) = flights.slot(key);
            core::ptr::eq(there, slot) && its != tag
        })
        .unwrap();
    assert!(flights.claim(7, 3).is_ok());
    let seen = flights.claim(other, 4).expect_err("the slot is taken");
    assert!(!seen.has_flight() && !seen.open() && !seen.free());
}

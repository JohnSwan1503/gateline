use std::{
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    time::{
        Duration,
        Instant,
    },
};

use super::*;
use crate::{
    Outcome,
    Policy,
    Scheduler,
    Submission,
    pool::Pool,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
    scheduler::still,
};

/// A pool whose clock stands still: a follower is in its window however long the test took.
fn pool(slots: u16, policy: Policy) -> (Pool<u64, u64>, Scheduler<u64, u64>) {
    let (pool, scheduler) = Pool::<u64, u64>::new(slots, 8, policy);
    pool.hand_clock(still);
    (pool, scheduler)
}

fn tick(scheduler: &mut Scheduler<u64, u64>) {
    tick_at(scheduler, still());
}

fn tick_at(scheduler: &mut Scheduler<u64, u64>, now: Instant) {
    scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
}

fn poll<'a>(enter: &mut Enter<'a, u64, u64>) -> Poll<Entered<'a, u64, u64>> {
    enter.poll(&mut Context::from_waker(Waker::noop()))
}

fn lead<'a>(enter: &mut Enter<'a, u64, u64>) -> Leader<'a, u64, u64> {
    match poll(enter) {
        Poll::Ready(Entered::Leader(leader)) => leader,
        _ => panic!("leads"),
    }
}

fn responded(enter: &mut Enter<'_, u64, u64>) -> u64 {
    match poll(enter) {
        Poll::Ready(Entered::Done(response)) => *response,
        _ => panic!("reads its leader's response"),
    }
}

fn read() -> Submission<u64> {
    Submission::new(Profile::read(), 7).with_key(7)
}

/// The key's slot: whether a flight is there, whether anyone has joined it, and how many
/// keys the scheduler reserves there.
fn slot(pool: &Pool<u64, u64>, key: u64) -> (bool, bool, u16) {
    let (leader, top, reserved) = pool.shared().flights.load(key);
    (leader != 0, top != 0, reserved)
}

/// Nothing in flight, nothing reserved for the key, and every slot back.
fn at_rest(pool: &Pool<u64, u64>) {
    assert_eq!(pool.status().busy(), 0, "every slot is back");
    assert_eq!(slot(pool, 7), (false, false, 0), "and the key is free");
}

#[test]
fn with_room_an_entry_leads_at_once_and_ends_with_no_tick() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    for keyed in [true, false] {
        let asked = if keyed {
            read()
        } else {
            Submission::new(Profile::read(), 7)
        };
        let mut a = pool.enter(asked);
        let leader = lead(&mut a);
        assert_eq!(pool.status().busy(), 1, "under a slot");
        assert_eq!(
            slot(&pool, 7),
            (keyed, false, 0),
            "its key names it, if it has one"
        );
        assert_eq!(leader.members().count(), 1);
        assert_eq!(leader.payload(), Some(&7));
        assert_eq!(leader.respond(8), Ok(()));
        leader.finish();
        at_rest(&pool);
    }
    // The scheduler heard of none of it, and has nothing to do.
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn an_entry_for_a_key_in_flight_joins_it_with_no_tick() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(poll(&mut b).is_pending(), "a follower waits for its leader");
    assert_eq!(pool.status().busy(), 1, "and it took no slot of its own");
    assert_eq!(slot(&pool, 7), (true, true, 0), "on the flight's list");
    assert_eq!(
        leader.members().count(),
        1,
        "which the leader does not walk"
    );
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    // The leader responded to it: nothing waits on the scheduler.
    assert_eq!(responded(&mut b), 8);
    drop(b);
    at_rest(&pool);
    // And the key leads at once again.
    let mut c = pool.enter(read());
    lead(&mut c).finish();
    at_rest(&pool);
    tick(&mut scheduler);
    at_rest(&pool);
}

/// A batch's members each read a response of their own, so work that batches and does not
/// coalesce is no follower of a flight, whatever is in flight for its key: by the callers' own
/// path as by the scheduler's. It once joined the flight there, and read the leader's response
/// as its own.
#[test]
fn an_entry_that_only_batches_joins_no_flight_for_its_key() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    // Other work under the same key: a lookup that batches, with a response of its own.
    let mut b = pool.enter(Submission::new(Profile::read_batched(), 9).with_key(7));
    assert_eq!(slot(&pool, 7), (true, false, 0), "not on the flight's list");
    // The scheduler's to attach: a group of its own, beside the flight.
    tick(&mut scheduler);
    let batch = lead(&mut b);
    assert_eq!(batch.payload(), Some(&9));
    assert_eq!(pool.status().busy(), 2, "under a slot of its own");
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    assert_eq!(batch.respond(10), Ok(()));
    batch.finish();
    tick(&mut scheduler);
    drop((a, b));
    at_rest(&pool);

    // Work that may coalesce or batch coalesces, as before: it reads the leader's response.
    let either = Profile::new(
        Access::Read,
        Hold::Brief,
        Sharing::Any,
        Priority::Interactive,
    );
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    let mut c = pool.enter(Submission::new(either, 9).with_key(7));
    assert_eq!(slot(&pool, 7), (true, true, 0), "on the flight's list");
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    assert_eq!(responded(&mut c), 8);
    drop((a, c));
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn three_callers_share_one_flight_and_another_key_is_in_flight_beside_it() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    // A second key that hashes elsewhere is none of its business.
    let mut other = pool.enter(Submission::new(Profile::read(), 1).with_key(8));
    let beside = lead(&mut other);
    assert_eq!(pool.status().busy(), 2);
    beside.finish();
    let mut b = pool.enter(read());
    let mut c = pool.enter(read());
    assert_eq!(pool.status().busy(), 1, "three callers, one flight");
    assert_eq!(leader.respond(3), Ok(()));
    leader.finish();
    for follower in [&mut b, &mut c] {
        assert_eq!(responded(follower), 3);
    }
    drop((b, c));
    at_rest(&pool);
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_follower_that_gives_up_is_passed_over_as_the_flight_ends() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    drop(b);
    assert_eq!(leader.respond(4), Ok(()));
    leader.finish();
    assert_eq!(responded(&mut c), 4);
    drop(c);
    at_rest(&pool);
    // Every index is free again: the one given up was finished with the rest. And a
    // flight everyone gives up, leader first, is the scheduler's to end.
    let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
    drop(all);
    tick(&mut scheduler);
    tick(&mut scheduler);
    at_rest(&pool);
    let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
    drop(all);
}

#[test]
fn a_flight_lost_with_a_follower_on_it_is_led_by_the_follower() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let first = lead(&mut a);
    let held = first.slot();
    let mut b = pool.enter(read());
    assert!(poll(&mut b).is_pending());
    drop(first);
    drop(a);
    assert_eq!(
        slot(&pool, 7),
        (false, false, 1),
        "the scheduler's now, under a reservation"
    );
    assert_eq!(pool.status().busy(), 1, "and still on its slot");
    tick(&mut scheduler);
    let second = lead(&mut b);
    assert_eq!(second.slot(), held, "the group keeps its slot");
    assert_eq!(pool.status().busy(), 1, "and holds it throughout");
    assert_eq!(second.respond(9), Ok(()));
    second.finish();
    tick(&mut scheduler);
    at_rest(&pool);
    // And a leader that entered and was never polled.
    let a = pool.enter(read());
    let mut b = pool.enter(read());
    drop(a);
    tick(&mut scheduler);
    lead(&mut b).finish();
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_dispatch_nobody_joined_is_over_when_its_leader_goes() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(read());
    drop(lead(&mut a));
    at_rest(&pool);
    drop(a);
    // And one that is never polled.
    let b = pool.enter(read());
    assert_eq!(pool.status().busy(), 1, "it left as it entered");
    drop(b);
    at_rest(&pool);
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_flight_that_ended_is_not_joined() {
    let (pool, _scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    // Over: the next caller leads a flight of its own, and reads nothing of the last.
    let mut b = pool.enter(read());
    let second = lead(&mut b);
    assert_eq!(second.respond(9), Ok(()));
    second.finish();
    at_rest(&pool);
}

/// How often the clock of the two tests below was read, each its own.
static READS: AtomicU64 = AtomicU64::new(0);
static READS_AS_A_WINDOW_CLOSES: AtomicU64 = AtomicU64::new(0);

/// A day after [`still`], counted.
fn a_day_later() -> Instant {
    READS.fetch_add(1, Ordering::Relaxed);
    still() + Duration::from_secs(86_400)
}

fn a_day_later_as_a_window_closes() -> Instant {
    READS_AS_A_WINDOW_CLOSES.fetch_add(1, Ordering::Relaxed);
    still() + Duration::from_secs(86_400)
}

#[test]
fn under_a_window_that_never_closes_a_flight_reads_no_clock() {
    let mut policy = Policy::for_slots(2);
    policy.coalesce_window = [Duration::MAX; 4];
    let (pool, _scheduler) = Pool::<u64, u64>::new(2, 8, policy);
    pool.hand_clock(a_day_later);
    let mut a = pool.enter(read());
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined in flight");
    assert_eq!(first.respond(5), Ok(()));
    first.finish();
    assert_eq!(responded(&mut b), 5);
    drop(b);
    at_rest(&pool);
    assert_eq!(
        READS.load(Ordering::Relaxed),
        0,
        "neither to say when it left, nor to ask whether the other was in time"
    );
    // A window that closes is counted from the moment the flight left.
    let (pool, _scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
    pool.hand_clock(a_day_later);
    let mut c = pool.enter(read());
    let second = lead(&mut c);
    assert_eq!(READS.load(Ordering::Relaxed), 1, "when it left");
    let mut d = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined in flight");
    assert_eq!(
        READS.load(Ordering::Relaxed),
        2,
        "and whether the other was in time"
    );
    assert_eq!(second.respond(6), Ok(()));
    second.finish();
    assert_eq!(responded(&mut d), 6);
}

#[test]
fn a_flight_that_left_under_no_window_is_not_joined_once_one_closes() {
    let mut policy = Policy::for_slots(2);
    policy.coalesce_window = [Duration::MAX; 4];
    let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, policy);
    pool.hand_clock(a_day_later_as_a_window_closes);
    let mut a = pool.enter(read());
    let first = lead(&mut a);
    assert_eq!(READS_AS_A_WINDOW_CLOSES.load(Ordering::Relaxed), 0);
    // The policy closes the window, and a tick publishes it.
    scheduler.policy_mut().coalesce_window = [Duration::from_millis(1); 4];
    tick_at(&mut scheduler, a_day_later_as_a_window_closes());
    // The flight is taken to have left as the pool began: older than it is, and past any
    // window that closes.
    let mut b = pool.enter(read());
    assert!(
        poll(&mut b).is_pending(),
        "not its to join: the scheduler's"
    );
    assert_eq!(slot(&pool, 7), (true, false, 0), "and on no list");
    tick_at(&mut scheduler, a_day_later_as_a_window_closes());
    let second = lead(&mut b);
    assert_ne!(second.slot(), first.slot(), "a group of its own");
    first.finish();
    assert_eq!(second.respond(5), Ok(()));
    second.finish();
    tick_at(&mut scheduler, a_day_later_as_a_window_closes());
    at_rest(&pool);
}

/// How far the clock of the test below has moved on, in nanoseconds.
static LATER: AtomicU64 = AtomicU64::new(0);

fn moved() -> Instant {
    still() + Duration::from_nanos(LATER.load(Ordering::Relaxed))
}

#[test]
fn a_request_too_late_for_a_flight_leads_the_next_and_the_key_stays_with_its_callers() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(2, 8, Policy::for_slots(2));
    pool.hand_clock(moved);
    let mut a = pool.enter(read());
    let first = lead(&mut a);
    // Two milliseconds after the flight left, past the window.
    LATER.store(2_000_000, Ordering::Relaxed);
    let mut b = pool.enter(read());
    assert!(
        poll(&mut b).is_pending(),
        "not its to join: the scheduler's"
    );
    assert_eq!(slot(&pool, 7), (true, false, 0), "and on no list");
    tick_at(&mut scheduler, moved());
    let second = lead(&mut b);
    assert_ne!(
        second.slot(),
        first.slot(),
        "a group of its own, by the moment the flight left"
    );
    assert_eq!(pool.status().busy(), 2);
    assert_eq!(slot(&pool, 7), (true, false, 1), "beside the flight");
    // A caller that comes now finds the key reserved, and is attached to the group.
    let mut c = pool.enter(read());
    tick_at(&mut scheduler, moved());
    assert!(poll(&mut c).is_pending());
    first.finish();
    assert_eq!(second.respond(5), Ok(()));
    second.finish();
    tick_at(&mut scheduler, moved());
    assert_eq!(responded(&mut c), 5);
    drop(c);
    at_rest(&pool);
    // The group retired, the key is its callers' again: the next leads at once.
    let mut d = pool.enter(read());
    let third = lead(&mut d);
    let mut e = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0));
    assert_eq!(third.respond(6), Ok(()));
    third.finish();
    assert_eq!(responded(&mut e), 6);
    drop(e);
    at_rest(&pool);
}

#[test]
fn work_the_scheduler_must_attach_waits_for_its_tick() {
    // A batch forms before it starts.
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(Submission::new(Profile::write_batched(), 1).with_key(7));
    assert!(
        poll(&mut a).is_pending(),
        "a batch is the scheduler's to form"
    );
    assert_eq!(pool.status().busy(), 0);
    tick(&mut scheduler);
    lead(&mut a).finish();
    tick(&mut scheduler);
    at_rest(&pool);
    // A policy that lets nobody follow a group in flight: identical requests share only if
    // the scheduler attaches them together.
    let mut policy = Policy::for_slots(2);
    policy.coalesce_window = [Duration::ZERO; 4];
    let (pool, mut scheduler) = self::pool(2, policy);
    let mut a = pool.enter(read());
    let mut b = pool.enter(read());
    assert!(poll(&mut a).is_pending());
    tick(&mut scheduler);
    let leader = lead(&mut a);
    assert_eq!(leader.members().count(), 2, "attached together, as ever");
    leader.finish();
    tick(&mut scheduler);
    assert!(matches!(poll(&mut b), Poll::Ready(Entered::NoResponse)));
    at_rest(&pool);
    // A request capped in how many it shares with is the scheduler's to count.
    let (pool, mut scheduler) = self::pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read().with_max_batch_size(2));
    assert!(poll(&mut a).is_pending());
    assert_eq!(slot(&pool, 7), (false, false, 0));
    tick(&mut scheduler);
    lead(&mut a).finish();
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_leader_with_no_room_waits_its_turn_and_its_flight_gathers_meanwhile() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(poll(&mut b).is_pending());
    assert_eq!(
        slot(&pool, 7),
        (true, false, 0),
        "it leads its key's flight"
    );
    // Whoever comes for the key joins it there, before the scheduler has even looked.
    let mut c = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0));
    tick(&mut scheduler);
    assert!(poll(&mut b).is_pending(), "one slot, and it is taken");
    let mut d = pool.enter(read());
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut b);
    assert_eq!(pool.status().busy(), 1);
    assert_eq!(
        slot(&pool, 7),
        (true, true, 0),
        "no group, and nothing reserved"
    );
    // And one that comes once it is in flight, in its window.
    let mut e = pool.enter(read());
    assert_eq!(second.respond(2), Ok(()));
    second.finish();
    for follower in [&mut c, &mut d, &mut e] {
        assert_eq!(responded(follower), 2);
    }
    drop((c, d, e));
    at_rest(&pool);
    tick(&mut scheduler);
    at_rest(&pool);
}

/// How far the clock of the test below has moved on, in nanoseconds.
static GRANTED_LATER: AtomicU64 = AtomicU64::new(0);

fn moved_since_grant() -> Instant {
    still() + Duration::from_nanos(GRANTED_LATER.load(Ordering::Relaxed))
}

#[test]
fn a_flight_that_waited_counts_its_window_from_the_grant() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    pool.hand_clock(moved_since_grant);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    scheduler.tick(moved_since_grant, &mut |_| unreachable!());
    // However long it waits, whoever comes joins it.
    GRANTED_LATER.store(5_000_000, Ordering::Relaxed);
    let mut c = pool.enter(read());
    assert_eq!(
        slot(&pool, 7),
        (true, true, 0),
        "a flight that waits is joined"
    );
    first.finish();
    scheduler.tick(moved_since_grant, &mut |_| unreachable!());
    let second = lead(&mut b);
    // Half a millisecond after it left: in the window.
    GRANTED_LATER.store(5_500_000, Ordering::Relaxed);
    let mut d = pool.enter(read());
    // Two milliseconds after: too late, and the scheduler's to attach.
    GRANTED_LATER.store(7_000_000, Ordering::Relaxed);
    let mut e = pool.enter(read());
    assert_eq!(second.respond(4), Ok(()));
    second.finish();
    for follower in [&mut c, &mut d] {
        assert_eq!(responded(follower), 4);
    }
    assert!(poll(&mut e).is_pending(), "not on the flight's list");
    scheduler.tick(moved_since_grant, &mut |_| unreachable!());
    let third = lead(&mut e);
    third.finish();
    drop((c, d));
    at_rest(&pool);
}

/// How far the clock of the test below has moved on, in nanoseconds.
static TICKED_LATER: AtomicU64 = AtomicU64::new(0);

fn moved_since_tick() -> Instant {
    still() + Duration::from_nanos(TICKED_LATER.load(Ordering::Relaxed))
}

/// The same for a leader that waited with the scheduler, behind another: its flight
/// leaves at the moment of the tick that hands it its slot.
#[test]
fn a_flight_granted_by_a_tick_counts_its_window_from_that_tick() {
    let (pool, mut scheduler) = Pool::<u64, u64>::new(1, 8, Policy::for_slots(1));
    pool.hand_clock(moved_since_tick);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut ahead = pool.enter(Submission::new(Profile::read(), 2).with_key(2));
    let mut b = pool.enter(read());
    scheduler.tick(moved_since_tick, &mut |_| unreachable!());
    first.finish();
    scheduler.tick(moved_since_tick, &mut |_| unreachable!());
    let second = lead(&mut ahead);
    TICKED_LATER.store(5_000_000, Ordering::Relaxed);
    second.finish();
    scheduler.tick(moved_since_tick, &mut |_| unreachable!());
    let third = lead(&mut b);
    // Half a millisecond after that tick: in the window.
    TICKED_LATER.store(5_500_000, Ordering::Relaxed);
    let mut c = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined");
    // Two milliseconds after it: too late.
    TICKED_LATER.store(7_000_000, Ordering::Relaxed);
    let mut d = pool.enter(read());
    assert_eq!(third.respond(4), Ok(()));
    third.finish();
    assert_eq!(responded(&mut c), 4);
    assert!(poll(&mut d).is_pending(), "not on the flight's list");
    scheduler.tick(moved_since_tick, &mut |_| unreachable!());
    let fourth = lead(&mut d);
    fourth.finish();
    drop(c);
    scheduler.tick(moved_since_tick, &mut |_| unreachable!());
    at_rest(&pool);
}

/// A pool whose scheduler sleeps, as a driver's does between ticks: only then does a
/// request wait where a slot given back is handed to it.
fn asleep(slots: u16) -> (Pool<u64, u64>, Scheduler<u64, u64>) {
    let (pool, scheduler) = pool(slots, Policy::for_slots(slots));
    assert!(scheduler.try_park());
    (pool, scheduler)
}

fn has_sole_waiter(pool: &Pool<u64, u64>) -> bool {
    pool.shared().sole_waiter.waiter() != 0
}

#[test]
fn a_leader_with_no_room_waits_as_the_sole_waiter_and_is_handed_its_slot_with_no_tick() {
    let (pool, scheduler) = asleep(1);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(
        has_sole_waiter(&pool),
        "no push: it waits where a give-back finds it"
    );
    assert!(!scheduler.notified(), "and nobody notified it");
    assert!(poll(&mut b).is_pending());
    assert_eq!(
        slot(&pool, 7),
        (true, false, 0),
        "its flight stands meanwhile"
    );
    // Whoever comes for the key joins the flight that waits.
    let mut c = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0));
    assert!(poll(&mut c).is_pending());
    // The slot goes from hand to hand: the flight leaves on it, with no tick.
    first.finish();
    assert!(!has_sole_waiter(&pool));
    assert_eq!(pool.shared().flights.look(7).waits(), 0, "it has left");
    assert!(!scheduler.notified(), "nothing for the scheduler to do");
    assert_eq!(pool.status().busy(), 1, "the slot never went back");
    let second = lead(&mut b);
    assert_eq!(second.members().count(), 1);
    assert_eq!(second.respond(5), Ok(()));
    second.finish();
    assert_eq!(responded(&mut c), 5);
    drop(c);
    at_rest(&pool);
}

#[test]
fn a_leader_that_waits_as_the_sole_waiter_and_gives_up_sends_whoever_joined_to_be_attached() {
    let (pool, mut scheduler) = asleep(1);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    assert!(has_sole_waiter(&pool));
    drop(b);
    assert!(!has_sole_waiter(&pool), "taken back out");
    assert!(
        scheduler.notified(),
        "whoever joined is the scheduler's to attach"
    );
    // It leads the key's next flight, and waits for the slot in its turn.
    tick(&mut scheduler);
    assert!(poll(&mut c).is_pending());
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut c);
    second.finish();
    at_rest(&pool);
}

/// Whoever hands a slot on claims the waiter first, and a caller that gives up from then
/// on can only leave word. The hand-over, taken here a step at a time as a give-back on
/// another thread would take it, finds the word: the flight is ended where it stood,
/// and whoever joined it reads no response.
#[test]
fn a_leader_that_goes_as_it_is_handed_its_slot_leaves_whoever_joined_with_no_response() {
    let (pool, scheduler) = asleep(1);
    let shared = pool.shared();
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    // The claim a give-back makes, and then the caller goes.
    let waiter = shared.sole_waiter.waiter();
    assert!(waiter != 0 && shared.sole_waiter.claim(waiter));
    drop(b);
    assert_eq!(
        slot(&pool, 7),
        (true, true, 0),
        "its flight stands: the hander's to end"
    );
    first.finish();
    let taken = crate::acquire::take(shared, Profile::read(), 1).expect("the slot is back");
    assert!(!crate::acquire::hand_slot(shared, waiter as u16, taken));
    shared.slots.release(taken);
    shared.status.release(1);
    assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
    drop(c);
    assert!(!scheduler.notified());
    at_rest(&pool);
}

#[test]
fn the_scheduler_leaves_a_leader_that_is_all_that_waits_where_a_slot_finds_it() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    // The scheduler is awake, so the leader is pushed: and the tick that pops it attaches
    // it in no group, with nothing to order it against.
    let mut b = pool.enter(read());
    assert!(!has_sole_waiter(&pool));
    tick(&mut scheduler);
    assert!(scheduler.try_park());
    assert!(has_sole_waiter(&pool));
    assert_eq!(slot(&pool, 7), (true, false, 0));
    first.finish();
    assert!(!scheduler.notified());
    let second = lead(&mut b);
    second.finish();
    at_rest(&pool);
    // With a slot free by the time it is popped, the tick hands it that slot there.
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut b);
    assert_eq!(pool.status().busy(), 1);
    second.finish();
    at_rest(&pool);
}

/// A more urgent request for the key of a flight whose leader waits as the sole waiter goes to
/// the scheduler, which joins it and moves the flight up, and the leader is taken from where
/// it waited and attached at that priority. So the flight goes as soon as the pool admits work
/// that urgent, as a group moved up does, with no slot given back.
#[test]
fn a_sole_waiters_flight_moved_up_goes_when_its_new_priority_may() {
    let mut policy = Policy::for_slots(2);
    policy.slot_limits[Priority::Interactive.index()] = 1;
    let (pool, mut scheduler) = pool(2, policy);
    assert!(scheduler.try_park());
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(has_sole_waiter(&pool), "interactive work has its one slot");
    let urgent = Profile::read().with_priority(Priority::Critical);
    let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
    assert!(
        scheduler.notified(),
        "more urgent than the flight that waits: the scheduler's"
    );
    tick(&mut scheduler);
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined to it");
    assert!(!has_sole_waiter(&pool), "and its leader is the scheduler's");
    let second = lead(&mut b);
    assert_eq!(
        pool.status().busy(),
        2,
        "on the slot kept for critical work"
    );
    assert_eq!(second.respond(9), Ok(()));
    second.finish();
    assert_eq!(responded(&mut c), 9);
    drop(c);
    first.finish();
    tick(&mut scheduler);
    at_rest(&pool);
}

/// The same with no slot to spare: the leader waits in a group at the priority its flight
/// was moved up to, and a caller that urgent joins the flight by its word from here.
#[test]
fn a_sole_waiters_flight_moved_up_is_joined_at_its_new_priority() {
    let (pool, mut scheduler) = asleep(1);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(has_sole_waiter(&pool));
    let urgent = Profile::read().with_priority(Priority::Critical);
    let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
    tick(&mut scheduler);
    assert!(!has_sole_waiter(&pool), "its leader is the scheduler's");
    let critical = Priority::Critical.index() as u8;
    assert_eq!(pool.shared().flights.look(7).waits(), critical);
    assert!(scheduler.try_park());
    let mut d = pool.enter(Submission::new(urgent, 7).with_key(7));
    assert!(!scheduler.notified(), "by the word, with no tick");
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut b);
    assert_eq!(second.respond(9), Ok(()));
    second.finish();
    assert_eq!(responded(&mut c), 9);
    assert_eq!(responded(&mut d), 9);
    drop((c, d));
    tick(&mut scheduler);
    at_rest(&pool);
}

/// A flight moved up while its leader waited as the sole waiter takes its place at its new
/// priority behind what already waits there, as a group that is moved up does.
#[test]
fn a_sole_waiters_flight_moved_up_goes_behind_what_waits_at_its_new_priority() {
    let (pool, mut scheduler) = asleep(1);
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(has_sole_waiter(&pool));
    let urgent = Profile::read().with_priority(Priority::Critical);
    // Critical work for another key, with no room and the sole waiter's place taken.
    let mut other = pool.enter(Submission::new(urgent, 9).with_key(9));
    let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
    tick(&mut scheduler);
    assert!(!has_sole_waiter(&pool));
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut other);
    assert!(poll(&mut b).is_pending(), "behind it");
    second.finish();
    tick(&mut scheduler);
    let third = lead(&mut b);
    assert_eq!(third.respond(3), Ok(()));
    third.finish();
    assert_eq!(responded(&mut c), 3);
    drop(c);
    tick(&mut scheduler);
    at_rest(&pool);
}

/// A request the scheduler joined to a flight whose leader waits as the sole waiter is
/// promoted past the flight's priority: the flight moves up, as for a more urgent request
/// joined to it.
#[test]
fn a_promotion_on_a_sole_waiters_flight_moves_it_up() {
    let mut policy = Policy::for_slots(2);
    policy.slot_limits[Priority::Interactive.index()] = 1;
    let (pool, mut scheduler) = pool(2, policy);
    assert!(scheduler.try_park());
    let mut cx = Context::from_waker(Waker::noop());
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(has_sole_waiter(&pool));
    let mut submitted = pool.submit(read());
    tick(&mut scheduler);
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined, by the scheduler");
    assert!(
        has_sole_waiter(&pool),
        "no more urgent than the flight: its leader waits where it did"
    );
    submitted.promote(Priority::Critical);
    tick(&mut scheduler);
    assert!(!has_sole_waiter(&pool));
    let second = lead(&mut b);
    assert_eq!(
        pool.status().busy(),
        2,
        "on the slot kept for critical work"
    );
    assert_eq!(second.respond(4), Ok(()));
    second.finish();
    match submitted.poll(&mut cx) {
        Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 4),
        other => panic!("reads the leader's response: {other:?}"),
    }
    drop(submitted);
    first.finish();
    tick(&mut scheduler);
    at_rest(&pool);
}

/// The scheduler finds a flight that waits, and whoever gives a slot back sends the
/// flight off before the scheduler has joined its request to it. It is the same flight:
/// the request is joined to it by the moment it left, and leads no group beside it.
#[test]
fn a_request_the_scheduler_joins_as_its_flight_is_sent_off_follows_it_all_the_same() {
    let (pool, mut scheduler) = asleep(1);
    let mut cx = Context::from_waker(Waker::noop());
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut b = pool.enter(read());
    assert!(has_sole_waiter(&pool));
    let mut submitted = pool.submit(read());
    // The scheduler's reservation, and the word it shows: a flight that waits.
    let seen = pool.shared().flights.reserve(7);
    assert_ne!(seen.waits(), 0);
    // A slot is handed on only past a scheduler that sleeps. So the hander looked before
    // that submission's push notified the scheduler, and found it as it is put back here.
    pool.park_state().begin_tick();
    assert!(scheduler.try_park());
    first.finish();
    assert_eq!(pool.shared().flights.look(7).waits(), 0, "handed its slot");
    assert!(scheduler.follow_under(seen, 7, submitted.index(), still()));
    pool.shared().flights.unreserve(7);
    assert_eq!(slot(&pool, 7), (true, true, 0), "joined");
    let second = lead(&mut b);
    assert_eq!(second.respond(6), Ok(()));
    second.finish();
    match submitted.poll(&mut cx) {
        Poll::Ready(Outcome::Done(response)) => assert_eq!(*response, 6),
        other => panic!("reads the leader's response: {other:?}"),
    }
    drop(submitted);
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_waiting_leader_that_gives_up_before_it_is_attached_leaves_its_followers_to_lead() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    let mut d = pool.enter(read());
    drop(b);
    // The scheduler rejects the leader, ends its flight, and attaches the rest afresh: the
    // first of them leads the key's flight, and the other joins it.
    tick(&mut scheduler);
    tick(&mut scheduler);
    assert_eq!(slot(&pool, 7), (true, true, 0));
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut c);
    assert_eq!(second.respond(3), Ok(()));
    second.finish();
    assert_eq!(responded(&mut d), 3);
    drop(d);
    at_rest(&pool);
}

#[test]
fn a_waiting_leader_that_gives_up_once_attached_leaves_its_followers_with_no_response() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    // Two leaders wait, so each is attached to a group, for its place in the queue.
    let mut ahead = pool.enter(Submission::new(Profile::read(), 2).with_key(2));
    let b = pool.enter(read());
    let mut c = pool.enter(read());
    tick(&mut scheduler);
    drop(b);
    first.finish();
    tick(&mut scheduler);
    let second = lead(&mut ahead);
    assert!(poll(&mut c).is_pending());
    second.finish();
    // Its group starts with nobody to run it, as a group whose leader went before its
    // grant does: the slot goes back, and whoever joined reads no response.
    tick(&mut scheduler);
    assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
    drop(c);
    at_rest(&pool);
    // Every index is free again.
    let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
    drop(all);
    tick(&mut scheduler);
    at_rest(&pool);
}

/// A request submitted for a key in flight is joined to the flight by the scheduler, and
/// a follower of that request, taken by name, is joined beside it: both read the leader's
/// response. Whether the follower comes round after what it follows or in the same tick.
#[test]
fn a_follower_of_a_request_on_a_flight_is_joined_beside_it() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut cx = Context::from_waker(Waker::noop());
    let done = |outcome: Poll<Outcome<'_, u64, u64>>| match outcome {
        Poll::Ready(Outcome::Done(response)) => *response,
        other => panic!("reads the leader's response: {other:?}"),
    };
    for together in [false, true] {
        let mut a = pool.enter(read());
        let first = lead(&mut a);
        let mut submitted = pool.submit(read());
        if !together {
            tick(&mut scheduler);
            assert_eq!(slot(&pool, 7), (true, true, 0), "joined, by the scheduler");
        }
        let mut follower = pool.follow(&submitted);
        let mut follower_of_follower = pool.follow(&follower);
        tick(&mut scheduler);
        assert!(submitted.poll(&mut cx).is_pending());
        assert!(follower.poll(&mut cx).is_pending());
        assert!(follower_of_follower.poll(&mut cx).is_pending());
        assert_eq!(first.respond(5), Ok(()));
        first.finish();
        assert_eq!(done(submitted.poll(&mut cx)), 5);
        assert_eq!(done(follower.poll(&mut cx)), 5);
        assert_eq!(done(follower_of_follower.poll(&mut cx)), 5);
        drop((submitted, follower, follower_of_follower));
        at_rest(&pool);
    }
    // Every index is free again.
    let all: Vec<_> = (0..8).map(|_| pool.enter(read())).collect();
    drop(all);
    tick(&mut scheduler);
    at_rest(&pool);
}

/// Work the policy will not take neither follows a flight nor keeps one: the scheduler
/// rejects it, as it rejects any such request, and a flight it began is ended with it,
/// with whoever joined in that moment attached afresh.
#[test]
fn work_the_policy_will_not_take_is_rejected_and_keeps_no_flight() {
    let mut policy = Policy::for_slots(2);
    policy.accepts = |profile| profile.priority() != Priority::Critical;
    let (pool, mut scheduler) = pool(2, policy);
    let unwanted = Profile::read().with_priority(Priority::Critical);
    // It claims its key's slot, as any leader does, and the take rejects it.
    let mut a = pool.enter(Submission::new(unwanted, 7).with_key(7));
    assert!(poll(&mut a).is_pending());
    assert_eq!(slot(&pool, 7), (true, false, 0));
    // A request the policy takes joins the flight that waits, for that moment.
    let mut b = pool.enter(read());
    assert_eq!(slot(&pool, 7), (true, true, 0));
    tick(&mut scheduler);
    assert!(matches!(poll(&mut a), Poll::Ready(Entered::Rejected)));
    tick(&mut scheduler);
    let leader = lead(&mut b);
    // And one the policy will not take does not join a flight in the air.
    let mut c = pool.enter(Submission::new(unwanted, 7).with_key(7));
    assert_eq!(slot(&pool, 7), (true, false, 0), "not on the list");
    tick(&mut scheduler);
    assert!(matches!(poll(&mut c), Poll::Ready(Entered::Rejected)));
    leader.finish();
    tick(&mut scheduler);
    at_rest(&pool);
}

#[test]
fn a_more_urgent_request_moves_a_waiting_flight_up() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    // Two flights wait for the one slot, in the order they came.
    let mut ahead = pool.enter(Submission::new(Profile::read(), 1).with_key(9));
    let mut b = pool.enter(read());
    tick(&mut scheduler);
    // A critical request for the second key is the scheduler's to join: it moves the
    // flight up, past the one that came first.
    let urgent = Profile::read().with_priority(Priority::Critical);
    let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
    assert_eq!(slot(&pool, 7), (true, false, 0), "not joined by its caller");
    tick(&mut scheduler);
    assert_eq!(slot(&pool, 7), (true, true, 0), "but by the scheduler");
    first.finish();
    tick(&mut scheduler);
    assert!(poll(&mut ahead).is_pending(), "passed, by priority");
    let second = lead(&mut b);
    assert_eq!(second.respond(1), Ok(()));
    second.finish();
    assert_eq!(responded(&mut c), 1);
    drop(c);
    tick(&mut scheduler);
    lead(&mut ahead).finish();
    at_rest(&pool);
}

#[test]
fn a_more_urgent_request_that_comes_before_the_leader_is_attached_moves_it_up_too() {
    let (pool, mut scheduler) = pool(1, Policy::for_slots(1));
    let mut a = pool.enter(Submission::new(Profile::read(), 1).with_key(1));
    let first = lead(&mut a);
    let mut ahead = pool.enter(Submission::new(Profile::read(), 1).with_key(9));
    let mut b = pool.enter(read());
    // The critical ring is popped first: the leader has no group yet when this joins.
    let urgent = Profile::read().with_priority(Priority::Critical);
    let mut c = pool.enter(Submission::new(urgent, 7).with_key(7));
    tick(&mut scheduler);
    assert_eq!(slot(&pool, 7), (true, true, 0));
    first.finish();
    tick(&mut scheduler);
    assert!(poll(&mut ahead).is_pending(), "passed, by priority");
    let second = lead(&mut b);
    second.finish();
    assert!(matches!(poll(&mut c), Poll::Ready(Entered::NoResponse)));
    drop(c);
    tick(&mut scheduler);
    lead(&mut ahead).finish();
    at_rest(&pool);
}

#[test]
fn a_submitted_request_is_joined_to_the_flight_by_the_scheduler() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    let mut ticket = pool.submit(read());
    tick(&mut scheduler);
    assert_eq!(pool.status().busy(), 1, "one flight, one slot");
    assert_eq!(
        slot(&pool, 7),
        (true, true, 0),
        "joined, and nothing reserved"
    );
    let mut cx = Context::from_waker(Waker::noop());
    assert!(ticket.poll(&mut cx).is_pending());
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    let Poll::Ready(Outcome::Done(response)) = ticket.poll(&mut cx) else {
        panic!("the leader responded to it")
    };
    assert_eq!(*response, 8);
    drop(response);
    drop(ticket);
    at_rest(&pool);
}

#[test]
fn two_keys_in_one_slot_with_one_tag_never_share_a_response() {
    let (pool, mut scheduler) = pool(2, Policy::for_slots(2));
    // A second key whose hash agrees with the first's in every bit the slot keeps.
    let flights = &pool.shared().flights;
    assert!(flights.claim(7, 1).is_ok());
    let twin = (8..)
        .find(|&key| flights.look(key).open())
        .expect("one in two million");
    flights.end(7);
    let mut a = pool.enter(read());
    let leader = lead(&mut a);
    let mut b = pool.enter(Submission::new(Profile::read(), 1).with_key(twin));
    assert_eq!(slot(&pool, 7), (true, true, 0), "let in by the tag");
    assert_eq!(leader.respond(8), Ok(()));
    leader.finish();
    // Its key is not the leader's: sent on to the scheduler, and it leads its own.
    assert!(poll(&mut b).is_pending());
    tick(&mut scheduler);
    let own = lead(&mut b);
    assert_eq!(own.payload(), Some(&1));
    own.finish();
    at_rest(&pool);
}

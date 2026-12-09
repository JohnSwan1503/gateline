use std::{
    sync::Arc,
    thread,
    time::Duration,
};

use super::*;

/// An entry for `index`, with a generation that differs from it in every bit, so a half that went
/// astray shows.
fn entry(index: u16) -> Entry {
    Entry {
        index,
        generation: !index,
    }
}

#[test]
fn an_entry_round_trips_through_its_bits_with_the_index_in_the_low_half() {
    for index in [0, 1, 7, 0x8000, u16::MAX] {
        for generation in [0, 1, 0x8000, u16::MAX] {
            let entry = Entry { index, generation };
            assert_eq!(Entry::from_bits(entry.to_bits()), entry);
        }
    }
    assert_eq!(
        Entry {
            index: 0x1234,
            generation: 0xabcd
        }
        .to_bits(),
        0xabcd_1234
    );
}

#[test]
fn ring_is_fifo_and_rounds_its_capacity_up() {
    let (ring, mut head) = Ring::new(5);
    assert_eq!(ring.capacity(), 8);
    assert!(ring.is_empty());
    assert_eq!(head.pop(), None);
    for value in 1..=5 {
        ring.push(value);
    }
    assert_eq!(ring.len(), 5);
    assert_eq!(head.peek(), Some(1));
    for value in 1..=5 {
        assert_eq!(head.pop(), Some(value));
    }
    assert_eq!(head.pop(), None);
    assert_eq!(head.peek(), None);
    assert_eq!(ring.stalls(), 0);
    assert_eq!(Ring::new(0).0.capacity(), 1);
    assert_eq!(Ring::new(1).0.capacity(), 1);
    assert_eq!(Ring::new(64).0.capacity(), 64);
}

#[test]
fn ring_wraps_round_for_many_laps() {
    let (ring, mut head) = Ring::new(4);
    for lap in 0..1000u32 {
        for value in 0..3 {
            ring.push(lap.wrapping_mul(3) + value);
        }
        for value in 0..3 {
            assert_eq!(head.pop(), Some(lap.wrapping_mul(3) + value), "lap {lap}");
        }
        assert_eq!(head.pop(), None);
    }
    assert_eq!(ring.stalls(), 0);
}

#[test]
fn a_position_claimed_but_not_published_holds_the_front() {
    let (ring, mut head) = Ring::new(4);
    // A producer that has its position but has not written yet.
    let position = ring.claim_position();
    ring.push(2);
    assert_eq!(ring.len(), 2);
    assert_eq!(
        head.pop(),
        None,
        "the front is not published; the one behind it is"
    );
    assert_eq!(head.peek(), None);
    ring.publish(position, 1);
    assert_eq!(head.pop(), Some(1));
    assert_eq!(head.pop(), Some(2));
}

#[test]
fn a_full_ring_makes_the_producer_wait_and_counts_it() {
    let (ring, mut head) = Ring::new(2);
    ring.push(1);
    ring.push(2);
    let producer = {
        let ring = Arc::clone(&ring);
        thread::spawn(move || ring.push(3))
    };
    thread::sleep(Duration::from_millis(20));
    assert!(!producer.is_finished(), "waiting for the consumer");
    assert_eq!(head.pop(), Some(1));
    producer.join().unwrap();
    assert_eq!(ring.stalls(), 1);
    assert_eq!(head.pop(), Some(2));
    assert_eq!(head.pop(), Some(3), "in order, still");
}

#[test]
fn many_producers_one_consumer_keeps_each_producers_order() {
    const PRODUCERS: u32 = 8;
    const EACH: u32 = if cfg!(miri) { 50 } else { 2000 };
    let (ring, mut head) = Ring::new((PRODUCERS * EACH) as usize);
    let producers: Vec<_> = (0..PRODUCERS)
        .map(|producer| {
            let ring = Arc::clone(&ring);
            thread::spawn(move || {
                for i in 0..EACH {
                    ring.push(producer * EACH + i);
                }
            })
        })
        .collect();
    let mut next = vec![0u32; PRODUCERS as usize];
    let mut received = 0;
    while received < PRODUCERS * EACH {
        if let Some(value) = head.pop() {
            let (producer, i) = (value / EACH, value % EACH);
            assert_eq!(
                i, next[producer as usize],
                "producer {producer} out of order"
            );
            next[producer as usize] += 1;
            received += 1;
        }
    }
    for producer in producers {
        producer.join().unwrap();
    }
    assert_eq!(head.pop(), None);
    assert_eq!(ring.stalls(), 0);
}

#[test]
fn queue_pops_the_most_urgent_first_and_in_order_within() {
    let (queue, mut consumer) = Queue::new(8);
    assert!(queue.is_empty());
    queue.push(Priority::BestEffort, entry(1));
    queue.push(Priority::Background, entry(2));
    queue.push(Priority::Critical, entry(3));
    queue.push(Priority::Background, entry(4));
    queue.push(Priority::Interactive, entry(5));
    assert_eq!(queue.len(), 5);
    assert_eq!(queue.ring(Priority::Background).len(), 2);
    assert_eq!(consumer.peek_from(Priority::Background), Some(entry(2)));
    assert_eq!(consumer.pop(), Some((Priority::Critical, entry(3))));
    assert_eq!(consumer.pop(), Some((Priority::Interactive, entry(5))));
    assert_eq!(
        consumer.pop_from(Priority::BestEffort),
        Some(entry(1)),
        "starvation timeout, say"
    );
    assert_eq!(consumer.pop(), Some((Priority::Background, entry(2))));
    assert_eq!(consumer.pop(), Some((Priority::Background, entry(4))));
    assert_eq!(consumer.pop(), None);
    assert!(queue.is_empty());
    assert_eq!(queue.stalls(), 0);
    assert_eq!(consumer.head(Priority::Critical).ring().capacity(), 8);
}

#[test]
fn the_consumer_is_one_handle_that_moves() {
    let (queue, mut consumer) = Queue::new(8);
    let queue = Arc::new(queue);
    let producer = {
        let queue = Arc::clone(&queue);
        thread::spawn(move || queue.push(Priority::Interactive, entry(42)))
    };
    producer.join().unwrap();
    let scheduler = thread::spawn(move || consumer.pop());
    assert_eq!(
        scheduler.join().unwrap(),
        Some((Priority::Interactive, entry(42)))
    );
}

#[test]
fn park_state_is_closed_under_or() {
    for state in ParkState::ALL {
        assert_eq!(ParkState::from_bits(state.discriminant()), state);
    }
    for a in ParkState::ALL {
        for b in ParkState::ALL {
            assert_eq!(a.record(b), b.record(a));
            assert_eq!(a.record(a), a);
            assert_eq!(
                ParkState::from_bits(a.discriminant() | b.discriminant()),
                a.record(b)
            );
        }
    }
    assert!(ParkState::Woken.parked() && ParkState::Woken.notified());
    assert!(!ParkState::Idle.parked() && !ParkState::Idle.notified());
    assert_eq!(
        ParkState::Parked.record(ParkState::Notified),
        ParkState::Woken
    );
}

#[test]
fn park_state_wakes_once_per_idle_period_and_never_loses_a_notification() {
    let park_state = AtomicParkState::new();
    assert_eq!(park_state.load(), ParkState::Idle);
    assert!(!park_state.notify(), "nobody asleep");
    assert_eq!(park_state.load(), ParkState::Notified);
    assert!(
        !park_state.park(),
        "notified since the last look: do not sleep"
    );
    assert_eq!(
        park_state.load(),
        ParkState::Idle,
        "and the park state is idle again"
    );

    assert_eq!(park_state.begin_tick(), ParkState::Idle);
    assert!(park_state.park(), "idle since the look: sleep");
    assert_eq!(park_state.load(), ParkState::Parked);
    assert!(park_state.is_parked());
    assert!(park_state.notify(), "the first producer wakes it");
    assert_eq!(park_state.load(), ParkState::Woken);
    assert!(!park_state.notify(), "the second does not");
    assert!(!park_state.notify());
    assert!(park_state.is_notified());
    assert_eq!(
        park_state.begin_tick(),
        ParkState::Woken,
        "returns what it found"
    );
    assert_eq!(park_state.load(), ParkState::Idle);
    assert!(park_state.park());
    park_state.begin_tick();
    assert!(!AtomicParkState::default().is_parked());
}

#[test]
fn park_state_hands_off_between_real_threads() {
    for _ in 0..if cfg!(miri) { 5 } else { 50 } {
        let park_state = Arc::new(AtomicParkState::new());
        let (queue, mut consumer) = Queue::new(64);
        let queue = Arc::new(queue);
        let scheduler = {
            let (park_state, queue) = (Arc::clone(&park_state), Arc::clone(&queue));
            thread::spawn(move || {
                let mut got = 0;
                loop {
                    park_state.begin_tick();
                    while let Some((_, entry)) = consumer.pop() {
                        got += entry.index;
                    }
                    if got == 1 + 2 + 3 + 4 {
                        return got;
                    }
                    if park_state.park() {
                        thread::park();
                    }
                    let _ = queue.len();
                }
            })
        };
        let producers: Vec<_> = (1..=4u16)
            .map(|group| {
                let (park_state, queue, scheduler) = (
                    Arc::clone(&park_state),
                    Arc::clone(&queue),
                    scheduler.thread().clone(),
                );
                thread::spawn(move || {
                    queue.push(Priority::Interactive, entry(group));
                    if park_state.notify() {
                        scheduler.unpark();
                    }
                })
            })
            .collect();
        for producer in producers {
            producer.join().unwrap();
        }
        assert_eq!(scheduler.join().unwrap(), 10);
    }
}

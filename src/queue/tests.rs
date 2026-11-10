use std::{
    sync::Arc,
    thread,
    time::Duration,
};

use super::*;

/// An entry for `index`, with a serial that differs from it in every bit, so a half that went
/// astray shows.
fn entry(index: u16) -> Entry {
    Entry {
        index,
        serial: !index,
    }
}

#[test]
fn an_entry_round_trips_through_its_bits_with_the_index_in_the_low_half() {
    for index in [0, 1, 7, 0x8000, u16::MAX] {
        for serial in [0, 1, 0x8000, u16::MAX] {
            let entry = Entry { index, serial };
            assert_eq!(Entry::from_bits(entry.to_bits()), entry);
        }
    }
    assert_eq!(
        Entry {
            index: 0x1234,
            serial: 0xabcd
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
fn a_ticket_taken_but_not_published_holds_the_front() {
    let (ring, mut head) = Ring::new(4);
    // A producer that has its ticket but has not written yet.
    let ticket = ring.take_ticket();
    ring.push(2);
    assert_eq!(ring.len(), 2);
    assert_eq!(
        head.pop(),
        None,
        "the front is not published; the one behind it is"
    );
    assert_eq!(head.peek(), None);
    ring.publish(ticket, 1);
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
    const EACH: u32 = 2000;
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
    queue.push(Urgency::Opportunistic, entry(1));
    queue.push(Urgency::Deferred, entry(2));
    queue.push(Urgency::Critical, entry(3));
    queue.push(Urgency::Deferred, entry(4));
    queue.push(Urgency::Interactive, entry(5));
    assert_eq!(queue.len(), 5);
    assert_eq!(queue.ring(Urgency::Deferred).len(), 2);
    assert_eq!(consumer.peek_from(Urgency::Deferred), Some(entry(2)));
    assert_eq!(consumer.pop(), Some((Urgency::Critical, entry(3))));
    assert_eq!(consumer.pop(), Some((Urgency::Interactive, entry(5))));
    assert_eq!(
        consumer.pop_from(Urgency::Opportunistic),
        Some(entry(1)),
        "patience, say"
    );
    assert_eq!(consumer.pop(), Some((Urgency::Deferred, entry(2))));
    assert_eq!(consumer.pop(), Some((Urgency::Deferred, entry(4))));
    assert_eq!(consumer.pop(), None);
    assert!(queue.is_empty());
    assert_eq!(queue.stalls(), 0);
    assert_eq!(consumer.head(Urgency::Critical).ring().capacity(), 8);
}

#[test]
fn the_consumer_is_one_handle_that_moves() {
    let (queue, mut consumer) = Queue::new(8);
    let queue = Arc::new(queue);
    let producer = {
        let queue = Arc::clone(&queue);
        thread::spawn(move || queue.push(Urgency::Interactive, entry(42)))
    };
    producer.join().unwrap();
    let scheduler = thread::spawn(move || consumer.pop());
    assert_eq!(
        scheduler.join().unwrap(),
        Some((Urgency::Interactive, entry(42)))
    );
}

#[test]
fn bell_is_closed_under_or() {
    for (i, state) in Bell::ALL.iter().enumerate() {
        assert_eq!(state.index(), i);
        assert_eq!(
            Bell::try_from_discriminant(state.discriminant()),
            Some(*state)
        );
    }
    assert_eq!(Bell::try_from_discriminant(0b100), None);
    for a in Bell::ALL {
        for b in Bell::ALL {
            assert_eq!(a.record(b), b.record(a));
            assert_eq!(a.record(a), a);
            assert_eq!(
                Bell::from_bits(a.discriminant() | b.discriminant()),
                a.record(b)
            );
        }
    }
    assert!(Bell::Woken.parked() && Bell::Woken.rung());
    assert!(!Bell::Quiet.parked() && !Bell::Quiet.rung());
    assert_eq!(Bell::Parked.record(Bell::Rung), Bell::Woken);
}

#[test]
fn bell_wakes_once_per_idle_period_and_never_loses_a_ring() {
    let bell = AtomicBell::new();
    assert_eq!(bell.load(), Bell::Quiet);
    assert!(!bell.ring(), "nobody asleep");
    assert_eq!(bell.load(), Bell::Rung);
    assert!(!bell.park(), "rung since the last look: do not sleep");
    assert_eq!(bell.load(), Bell::Quiet, "and the bell is quiet again");

    assert_eq!(bell.looking(), Bell::Quiet);
    assert!(bell.park(), "quiet since the look: sleep");
    assert_eq!(bell.load(), Bell::Parked);
    assert!(bell.is_parked());
    assert!(bell.ring(), "the first producer wakes it");
    assert_eq!(bell.load(), Bell::Woken);
    assert!(!bell.ring(), "the second does not");
    assert!(!bell.ring());
    assert!(bell.is_rung());
    assert_eq!(bell.looking(), Bell::Woken, "returns what it found");
    assert_eq!(bell.load(), Bell::Quiet);
    assert!(bell.park());
    bell.looking();
    assert!(!AtomicBell::default().is_parked());
}

#[test]
fn bell_hands_off_between_real_threads() {
    for _ in 0..50 {
        let bell = Arc::new(AtomicBell::new());
        let (queue, mut consumer) = Queue::new(64);
        let queue = Arc::new(queue);
        let scheduler = {
            let (bell, queue) = (Arc::clone(&bell), Arc::clone(&queue));
            thread::spawn(move || {
                let mut got = 0;
                loop {
                    bell.looking();
                    while let Some((_, entry)) = consumer.pop() {
                        got += entry.index;
                    }
                    if got == 1 + 2 + 3 + 4 {
                        return got;
                    }
                    if bell.park() {
                        thread::park();
                    }
                    let _ = queue.len();
                }
            })
        };
        let producers: Vec<_> = (1..=4u16)
            .map(|trip| {
                let (bell, queue, scheduler) = (
                    Arc::clone(&bell),
                    Arc::clone(&queue),
                    scheduler.thread().clone(),
                );
                thread::spawn(move || {
                    queue.push(Urgency::Interactive, entry(trip));
                    if bell.ring() {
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

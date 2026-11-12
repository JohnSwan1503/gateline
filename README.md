# gateline

A pool of slots and the scheduler that hands them out, built from lock-free words.

A slot is whatever bounds how much runs at once: a connection, a worker, a permit. A caller
says how its work behaves, and the pool decides who goes next. One admission decision does the
work of a semaphore, a priority queue, a single-flight group and a batcher, so those four are
not stacked on top of each other and kept in step by hand.

> **Status:** pre-release, version 0.0.0. Not on crates.io yet, and the API may still change.

## What the pool decides

- **Urgency.** Four levels: critical, interactive, deferred, opportunistic. The most urgent
  work goes first, and each level has its own share of the slots. Deferred work is not
  starved: once it has waited the policy's patience it goes ahead of interactive work.
  Opportunistic work that finds no room is turned away, not queued. A request that waits can
  be promoted.
- **Weight.** A request can weigh more than one. Each urgency stops being admitted once the
  weight in flight reaches its mark, so a few heavy jobs do not count the same as a few light
  ones.
- **Sharing.** Identical requests, by key, ride one trip and read one answer, in place and
  uncopied. Distinct requests to the same key batch into one trip with an answer each, capped
  by count and by weight. `Pool::ride` takes another ticket for an answer already asked for.
- **Exclusion.** An exclusive job fences the pool: admission stops for all but what the policy
  lets past, the work in flight drains, the job runs, and the fence comes down. By default
  brief critical work may pass, in one slot beside the job.
- **Shedding.** A floor holds back everything below an urgency until it is lowered again.

## Three ways to run work

| | Who runs the work | What the caller awaits | Closest familiar tool |
|---|---|---|---|
| `Pool::submit` | a runner you supply, handed each trip by a dispatch closure | an `Outcome`: the answer, read in place | a worker or connection pool with a queue in front |
| `Pool::lease` | the caller, under the slot it is given | a `Lease`, which gives the slot back when dropped | a semaphore permit |
| `Pool::enter` | the first caller for a key, once, for everyone waiting on that key | a `Turn`: lead the work, or read the leader's answer | single-flight |

All three wait in one order. A lease takes its turn by urgency with everything submitted and
entered, and stops at a fence like the rest. With room and nothing waiting, it is two atomic
instructions and never reaches the scheduler. An entry that finds room, nothing waiting and
no trip open for its key leads at once the same way.

## A tour

With the `tokio` feature, the scheduler is one task on the runtime:

```rust
use gateline::{
    Outcome, Policy, Pool, Submission, Turn, driver,
    profile::{Profile, Urgency},
};

/// Callers asking for the same user at the same moment share one lookup.
async fn lookup(pool: &Pool<String, usize>, user: u64) -> Option<usize> {
    // The same key is the same work. A key of zero is no key.
    let read = Submission::new(Profile::read(), format!("users/{user}")).keyed(user);
    match pool.enter(read).ok()?.await {
        // First in for this key: run it once, under a slot, for everyone waiting on it.
        Turn::Lead(lead) => {
            let found = lead.payload().map_or(0, String::len); // the query goes here
            let _ = lead.answer(found);
            lead.finish();
            Some(found)
        }
        // Someone else ran it. Their answer is read where they put it.
        Turn::Done(answer) => Some(*answer),
        Turn::Unanswered | Turn::Refused => None,
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Eight slots, and room for 256 requests in flight. A `String` goes to whoever
        // runs the work, and a `usize` comes back.
        let (pool, scheduler) = Pool::<String, usize>::new(8, 256, Policy::for_slots(8));

        // The scheduler is one task. It hands each trip it sends to a runner.
        let runner = pool.clone();
        let scheduler = driver::tokio::spawn(pool.clone(), scheduler, move |departure| {
            let pool = runner.clone();
            tokio::spawn(async move {
                for member in pool.members(&departure) {
                    if let Some(text) = pool.payload(member) {
                        let _ = pool.answer(member, text.len());
                    }
                }
                pool.complete(&departure);
            });
        });

        // submit: a runner does the work.
        let ticket = pool
            .submit(Submission::new(Profile::write(), "hello".to_string()))
            .unwrap();
        let Outcome::Done(answer) = ticket.await else {
            panic!("answered")
        };
        assert_eq!(*answer, 5);
        drop(answer);

        // lease: the caller does the work, under a slot. Critical work goes first.
        let urgent = Profile::write().with_urgency(Urgency::Critical);
        let lease = pool.lease(urgent).unwrap().await.expect("not refused");
        assert!((1..=8).contains(&lease.slot()));
        drop(lease);

        // enter: keyed work the callers run, once per key however many ask at once.
        let other = {
            let pool = pool.clone();
            tokio::spawn(async move { lookup(&pool, 7).await })
        };
        assert_eq!(lookup(&pool, 7).await, Some(7));
        assert_eq!(other.await.unwrap(), Some(7));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

Without tokio, `driver::spawn` runs the same scheduler on a thread, and tickets, leases and
entries are plain futures for whatever executor the caller has. The crate's front page has
that version.

## Describing work

A `Profile` is four answers about a piece of work, and a `Submission` adds what it carries
and what it may share with:

```rust
use gateline::{
    Submission,
    profile::{Effect, Hold, Profile, Sharing, Urgency},
};

// Three ready-made profiles.
let read = Profile::read(); // read-only, brief, rideable, interactive
let write = Profile::write(); // a write, brief, singular, interactive
let batched = Profile::write_batched(); // a write that may share a trip with others

// Or all four, checked as it is built. In a `const`, a profile whose sharing asks for more
// than its effect and hold allow does not compile.
const REPORT: Profile = Profile::new(
    Effect::ReadOnly,
    Hold::Long,
    Sharing::Rideable,
    Urgency::Deferred,
);

let submission = Submission::new(batched, "row")
    .keyed(42) // the same key is the same group
    .weighing(3) // counts three against the weight marks
    .sharing_at_most(16) // in a batch of at most sixteen
    .carrying_at_most(64); // that weighs at most sixty-four

assert_eq!(read.urgency(), write.urgency());
assert_eq!(REPORT.urgency(), Urgency::Deferred);
assert_eq!(submission.weight, 3);
```

The scheduler decides by a `Policy`: plain data, built with `Policy::for_slots` and changed
field by field. It holds each urgency's share of the slots and its weight mark, the patience
deferred work is owed, how long after a trip departs an identical request may still ride it,
how long a batch is held to grow, and what may pass a fence.

## How it is built

- **No runtime inside.** The core never sleeps, spawns, or reads a clock it was not handed.
  `Scheduler::pass` does one bounded round of work and says when it next has something timed
  to do. A driver is the loop around it: `driver::spawn` on a thread, `driver::tokio::spawn`
  on a task. A test can call `pass` by hand, with a clock of its own. A driver hands the pool
  its clock too, and a caller that leads keyed work without the scheduler reads it once, to
  say when the work left for whoever may still ride it.
- **Lock-free words.** The pool's state is a handful of packed atomic words, each moved by one
  instruction: an add, an or, a swap, a compare-and-swap. The pool and the scheduler take no
  lock. One driver does: `driver::tokio::spawn_combining` keeps the scheduler behind a mutex,
  so that a caller who finds it asleep can pass in its place, and callers only ever
  `try_lock` it. Under that driver a caller also dispatches its own submission when nothing
  is left to decide, and its runner finishes it. One wait is left there, for now: a finisher
  that finds another still waking the caller of the same request index spins until it lets
  go.
- **No allocation after `Pool::new`.** Every table is sized when the pool is made. The
  benchmarks count allocations, and every row reads zero per operation.
- **One scheduler.** One thread or task forms every trip and finds a slot for whatever has to
  wait. Callers and runners hand it work through lock-free rings and are woken through their
  own wakers. A caller that leaves it nothing to decide, with room, nothing waiting at its
  urgency or above and no trip open for its key, takes its own slot, as a lease always has.
  If a request then comes to share that work, the scheduler gives it a trip as it stands.
- **Answers read in place.** A runner puts an answer once, and every reader holds a reference
  into that one cell. The answer type need not be `Clone`.
- **No dependencies** unless the `tokio` feature is on.

It uses `unsafe`, for the cells that hold payloads and answers and for the waker slots. Each
block says what it relies on. The words are checked under [loom](https://github.com/tokio-rs/loom),
37 models of their interleavings; the pool and scheduler are tested pass by pass; and the
drivers are tested on real threads and on a multi-thread tokio runtime.

## What it costs

Measured on an 8-core aarch64 Linux machine with Rust 1.99.1, by the benchmarks in `benches/`.
Nanoseconds per operation, so lower is better.

Tokio tasks on four workers each take a slot, hold it across one yield, and give it back
(`cargo bench --bench models --features tokio`, medians of seven runs). Each way in is read
against the crates a user would reach for in its place, and against what one would build from
tokio's semaphore:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| the loop with nothing in it | 271 | 139 | 52 | 52 |
| **A slot to work under** | | | | |
| `tokio::sync::Semaphore` | 286 | 334 | 186 | 522 |
| `async_lock::Semaphore` | 286 | 310 | 220 | 214 |
| `asyncband::semaphore::Semaphore` | 293 | 325 | 194 | 605 |
| `saa::Semaphore` | 294 | 39,750 | 106 | 8,555 |
| `tower::limit::ConcurrencyLimit` | 294 | 353 | 211 | 588 |
| `Pool::lease` | 302 | 466 | 66 | 324 |
| `Pool::lease`, combining driver | 290 | 438 | 66 | 327 |
| **Keyed work, run once for everyone who asks** | | | | |
| a tokio semaphore, and a map of keys in flight behind a mutex | 352 | 385 | 462 | 672 |
| the same, the map in sixty-four parts | 355 | 386 | 211 | 622 |
| `asyncband`'s semaphore and its single-flight `Group` | 356 | 384 | 430 | 840 |
| `Pool::enter` | 351 | 488 | 108 | 418 |
| `Pool::enter`, combining driver | 341 | 485 | 108 | 425 |
| **Work a runner performs** | | | | |
| a tokio permit, a spawned task, and its answer through a oneshot | 449 | 396 | 287 | 728 |
| the same, its answer through the task's handle | 435 | 535 | 271 | 514 |
| `Pool::submit` | 662 | 619 | 836 | 682 |
| `Pool::submit`, combining driver | 410 | 499 | 693 | 628 |

- With one task, every row is mostly the task's own yield: the loop with nothing in it
  reads 271 ns.
- With a slot for every task, a lease and an entry never meet the scheduler. A lease is 66 ns;
  `saa`'s semaphore, which is one word too, is 106, and the others 186 to 220. An entry is 108
  against 211 to 462.
- With four slots for sixteen tasks, most requests queue. A lease is 324 to 327 ns against 522
  to 605 for tokio's semaphore, `asyncband`'s and tower's limit, which hand a permit to
  whoever has waited longest as the pool does; an entry 418 to 425 against 622 to 840; and a
  submission 628 to 682 against 514 to 728.
- `async_lock::Semaphore` reads 214 ns there because it hands nothing over: a permit given
  back goes to whoever asks next, and 95 acquires in 100 find one free at once, with twelve
  tasks waiting. With two tasks for one slot, one task takes the permit for all its 20,000
  operations while the other waits; in every other row here the two end together.
- With two tasks for one slot, every crate but `saa` is faster than a lease, 310 to 353 ns
  against 438 to 466, and so is what is built on a semaphore for a key, 384 to 386 against
  485 to 488. Every handover goes through the scheduler.
- `saa::Semaphore` reads 39,750 ns there, and 8,555 with four slots for sixteen tasks. A
  waiter of its spins for a fixed time before it sleeps, which suits a permit held for
  nanoseconds and not one held across a yield: on one worker every acquire that waits costs
  about 45,000 ns.
- With a slot for every task, `submit` costs 693 to 836 ns where a permit and a spawned task
  cost 271 to 287. Its dispatch closure runs on one thread at a time, and its runners are
  spawned from wherever that is.

The crates are there for scale: none of them orders anything by urgency, and only
`asyncband`'s group shares anything. They are tokio 1.54.1, async-lock 3.5.0, asyncband 0.7.4,
saa 5.6.4 and tower 0.5.3, and all but tokio are compiled only into a build made with
`--cfg rivals`, which `benches/study/variants.py --runs 7 rivals=rivals` makes and runs; the
table is from that build. Read small differences with care. The first two columns
move from run to run: over those seven runs the loop with nothing in it read between 246 and
295 ns with one task. And the semaphore's row, which has none of this crate's code in it, has
read 184 ns at sixteen tasks in one build and 225 in another. `benches/study/` has where the
time goes, cell by cell, and the scripts that compare two trees.

The parts, on their own (`cargo bench --bench words --features internals`):

| | ns |
|---|---:|
| `AtomicU64::fetch_add`, one thread, for scale | 1.6 |
| take a slot from the ledger and give it back | 3.2 |
| claim an index and release it | 3.3 |
| push to a ring and pop it | 3.8 |
| take a lease with room and give it back | 9.0 |
| ride a request already in flight, on one thread that also schedules | 20 |
| submit a request, schedule it, complete it, on one thread | 44 |
| queue for a lease, be handed the slot, give it back, on one thread | 77 |
| submit, schedule, complete, from one caller's thread to a scheduler thread and back | 361 |
| the same with four callers, per request | 171 |

On aarch64 Linux these need `-C target-feature=+lse`, which this repository sets in
`.cargo/config.toml`. Without it every atomic read-modify-write is a call to a helper, and a
crate that depends on this one does not inherit the setting: set it in the build that uses
it.

## Using it

Until it is published:

```toml
[dependencies]
gateline = { git = "https://github.com/JohnSwan1503/gateline", features = ["tokio"] }
```

Features:

- `tokio`: the task driver, `driver::tokio`. Nothing else depends on tokio.
- `internals`: opens the crate's own modules to its benchmarks and layout tests. Not an API.

## Working on it

The toolchain is pinned in `rust-toolchain.toml`, and the edition is 2024.

```sh
cargo test --features tokio,internals
cargo test --release --features tokio,internals   # three tests pin exact words in release
RUSTFLAGS="--cfg loom" cargo test --lib loom_     # the models; about six minutes
cargo clippy --all-targets --features tokio,internals -- -D warnings
cargo +nightly fmt                                # rustfmt.toml uses unstable options
```

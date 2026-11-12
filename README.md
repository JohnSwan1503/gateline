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

// A key that is not a number already is hashed: equal keys agree anywhere in the process.
let by_path = |path: &str| Submission::new(read, ()).keyed_by(path);
assert_eq!(by_path("users/7").key, by_path("users/7").key);
```

A key is all the pool knows of what the work is. Requests with equal keys are the same work to
it, and one may read another's answer; keys are compared whole, so two that differ never
share. `keyed` takes a number that names the work already, a row's id. `keyed_by` takes
anything that hashes, a path or a tenant and a row, and keys by its hash under a key the
process draws at random: nobody outside can choose keys that collide, and two different keys
in flight together share an answer once in 2^64.

The scheduler decides by a `Policy`: plain data, built with `Policy::for_slots` and changed
field by field. It holds each urgency's share of the slots and its weight mark, the patience
deferred work is owed, how long after a trip departs an identical request may still ride it,
how long a batch is held to grow, and what may pass a fence.

## Behind a tower service

With the `tower` feature, `gateline::tower::AdmitLayer` puts a pool in front of a
[tower](https://docs.rs/tower) service. Each request takes a slot before the service is called
and gives it back as its response comes, which is what `tower::limit::ConcurrencyLimit` does
with a semaphore; here a closure reads from each request what it asks of the pool.

```rust
use std::convert::Infallible;

use gateline::{
    Policy, Pool, driver,
    profile::{Profile, Urgency},
    tower::AdmitLayer,
};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Eight requests at once, and room for 256 to wait their turn.
        let (pool, scheduler) = Pool::<(), ()>::new(8, 256, Policy::for_slots(8));
        let scheduler = driver::tokio::spawn(pool.clone(), scheduler, |_| {
            unreachable!("a layer leases: nothing is dispatched")
        });

        // A health check goes ahead of whatever is waiting, and an upload counts for four.
        let admit = AdmitLayer::new(pool.clone(), |path: &&'static str| match *path {
            "/health" => (Profile::read().with_urgency(Urgency::Critical), 1),
            "/upload" => (Profile::write(), 4),
            _ => (Profile::read(), 1),
        });
        let service = ServiceBuilder::new()
            .layer(admit)
            .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });

        assert_eq!(service.oneshot("/health").await, Ok(7));

        // Shed load: nothing less urgent than interactive is admitted until this is lowered.
        pool.raise_floor(Urgency::Interactive);

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

It is `Pool::lease` and no more, so it is not a fourth way in: a request waits in the one order
everything leased, entered and submitted waits in, and the same pool can stand behind a
service and be used by hand. A response is the service's own, or `Error::Full` if the pool
had no room for the request to wait, `Error::Refused` if the pool turned it away, or
`Error::Service` with the service's error. The service must be `Clone`: its slot is asked for
when a request is called, since only then is it known what the request asks.

`tower::ShareLayer` is `Pool::enter` the same way, for work that is the same whoever asks.
Requests that carry the same key at once take one slot between them: the first calls the
service, and the rest are handed clones of its response.

```rust
use std::convert::Infallible;

use gateline::{Policy, Pool, Submission, driver, profile::Profile, tower::ShareLayer};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // The pool's answers are the service's responses.
        let (pool, scheduler) = Pool::<(), usize>::new(8, 256, Policy::for_slots(8));
        let scheduler = driver::tokio::spawn(pool.clone(), scheduler, |_| {
            unreachable!("a layer enters: nothing is dispatched")
        });

        // The same path, asked for at the same moment, is looked up once.
        let share = ShareLayer::new(pool, |path: &&'static str| {
            Submission::from(Profile::read()).keyed_by(path)
        });
        let service = ServiceBuilder::new()
            .layer(share)
            .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });

        let other = tokio::spawn(service.clone().oneshot("/users/7"));
        assert_eq!(service.oneshot("/users/7").await, Ok(8));
        assert_eq!(other.await.unwrap(), Ok(8));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

If the first request's call fails, the error is its own and the rest ask again; if it goes
away part way, the next request aboard calls, for a read.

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
  is left to decide, behind no lock, and its runner finishes it.
- **No allocation after `Pool::new`.** Every table is sized when the pool is made. The
  benchmarks count allocations, and every row reads zero per operation.
- **One scheduler.** One thread or task forms every trip and finds a slot for whatever has to
  wait. Callers and runners hand it work through lock-free rings and are woken through their
  own wakers. A caller that leaves it nothing to decide, with room, nothing waiting at its
  urgency or above and no trip open for its key, takes its own slot, as a lease always has.
  If a request then comes to share that work, the scheduler gives it a trip as it stands.
- **Answers read in place.** A runner puts an answer once, and every reader holds a reference
  into that one cell. The answer type need not be `Clone`.
- **No dependencies** unless a feature asks: `tokio` for tokio, and `tower` for
  `tower-layer`, `tower-service` and `pin-project-lite`.

It uses `unsafe`, for the cells that hold payloads and answers and for the waker slots. Each
block says what it relies on. The words are checked under [loom](https://github.com/tokio-rs/loom),
37 models of their interleavings; the pool and scheduler are tested pass by pass; and the
drivers are tested on real threads and on a multi-thread tokio runtime.

## What it costs

Measured on an 8-core aarch64 Linux machine with Rust 1.99.1, by the benchmarks in `benches/`.
Nanoseconds per operation, so lower is better.

Tokio tasks on four workers each take a slot, hold it across one yield, and give it back
(`cargo bench --bench models --features tokio,tower`, medians of seven runs). Each way in is read
against the crates a user would reach for in its place, and against what one would build from
tokio's semaphore:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| the loop with nothing in it | 264 | 139 | 52 | 52 |
| **A slot to work under** | | | | |
| `tokio::sync::Semaphore` | 284 | 325 | 184 | 518 |
| `async_lock::Semaphore` | 283 | 309 | 211 | 214 |
| `asyncband::semaphore::Semaphore` | 302 | 340 | 194 | 614 |
| `saa::Semaphore` | 299 | 40,416 | 104 | 8,580 |
| `Pool::lease` | 276 | 456 | 66 | 321 |
| `Pool::lease`, combining driver | 268 | 432 | 66 | 328 |
| **The same, as a tower layer round a service** | | | | |
| `tower::limit::ConcurrencyLimit` | 287 | 358 | 212 | 586 |
| `gateline::tower::Admit` | 284 | 449 | 85 | 355 |
| `gateline::tower::Admit`, combining driver | 287 | 449 | 85 | 362 |
| **Keyed work, run once for everyone who asks** | | | | |
| a tokio semaphore, and a map of keys in flight behind a mutex | 358 | 383 | 441 | 668 |
| the same, the map in sixty-four parts | 367 | 376 | 211 | 621 |
| `asyncband`'s semaphore and its single-flight `Group` | 342 | 389 | 432 | 860 |
| `Pool::enter` | 352 | 479 | 108 | 417 |
| `Pool::enter`, combining driver | 343 | 482 | 108 | 422 |
| `gateline::tower::Share` | 358 | 527 | 122 | 454 |
| `gateline::tower::Share`, combining driver | 357 | 506 | 122 | 461 |
| **Work a runner performs** | | | | |
| a tokio permit, a spawned task, and its answer through a oneshot | 424 | 375 | 284 | 735 |
| the same, its answer through the task's handle | 436 | 529 | 269 | 517 |
| `Pool::submit` | 647 | 608 | 829 | 671 |
| `Pool::submit`, combining driver | 408 | 489 | 264 | 626 |

- With one task, every row is mostly the task's own yield: the loop with nothing in it
  reads 264 ns.
- With a slot for every task, a lease and an entry never meet the scheduler. A lease is 66 ns;
  `saa`'s semaphore, which is one word too, is 104, and the others 184 to 211. An entry is 108
  against 211 to 441.
- With a slot for every task, a submission under the combining driver never meets it
  either: its caller takes the slot and calls the dispatch closure itself, and its runner is
  spawned on the caller's own worker. 264 ns, where a permit and a spawned task cost 269 to
  284. Under the task driver, whose dispatch runs in the task alone, it is 829.
- With four slots for sixteen tasks, most requests queue. A lease is 321 to 328 ns against 518
  for tokio's semaphore and 614 for `asyncband`'s, which hand a permit to whoever has waited
  longest as the pool does; an entry 417 to 422 against 621 to 860; and a submission 626 to
  671 against 517 to 735.
- As a tower layer the pool costs a lease and one count on its handle: 85 ns with a slot for
  every task against 212 for tower's own limit, and 355 to 362 against 586 with four slots for
  sixteen. A call shared by key costs an entry and a clone of the response: 122, and 454 to
  461.
- `async_lock::Semaphore` reads 214 ns with four slots for sixteen tasks because it hands
  nothing over: a permit given back goes to whoever asks next, and 95 acquires in 100 find one
  free at once, with twelve tasks waiting. With two tasks for one slot, one task takes the
  permit for all its 20,000 operations while the other waits; in every other row here the two
  end together.
- With two tasks for one slot, every crate but `saa` is faster than a lease, 309 to 358 ns
  against 432 to 456, and so is what is built on a semaphore for a key, 376 to 389 against
  479 to 482. Every handover goes through the scheduler.
- `saa::Semaphore` reads 40,416 ns there, and 8,580 with four slots for sixteen tasks. A
  waiter of its spins for a fixed time before it sleeps, which suits a permit held for
  nanoseconds and not one held across a yield: on one worker every acquire that waits costs
  about 45,000 ns.

The crates are there for scale: none of them orders anything by urgency, and only
`asyncband`'s group shares anything. They are tokio 1.54.1, async-lock 3.5.0, asyncband 0.7.4,
saa 5.6.4 and tower 0.5.3, and all but tokio are compiled only into a build made with
`--cfg rivals`, which `benches/study/variants.py --runs 7 --features tokio,tower rivals=rivals`
makes and runs; the table is from that build. Read small differences with care. The first
two columns move from run to run: over those seven runs the loop with nothing in it read
between 244 and 277 ns with one task. And the semaphore's row, which has none of this crate's
code in it, has read 184 ns at sixteen tasks in one build and 225 in another.
`benches/study/` has where the time goes, cell by cell, and the scripts that compare two
trees.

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
- `tower`: the layers, `tower::AdmitLayer` and `tower::ShareLayer`. They need no runtime of
  their own.
- `internals`: opens the crate's own modules to its benchmarks and layout tests. Not an API.

## Working on it

The toolchain is pinned in `rust-toolchain.toml`, and the edition is 2024.

```sh
cargo test --features tokio,tower,internals
cargo test --release --features tokio,tower,internals   # three tests pin exact words in release
RUSTFLAGS="--cfg loom" cargo test --lib loom_           # the models; about six minutes
cargo clippy --all-targets --features tokio,tower,internals -- -D warnings
cargo +nightly fmt                                      # rustfmt.toml uses unstable options
```

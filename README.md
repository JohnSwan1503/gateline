# gateline

A pool of slots and the scheduler that hands them out, built from lock-free words.

A slot is whatever bounds how much runs at once: a connection, a worker, a permit. A caller
says how its work behaves, and the pool decides who goes next. One admission decision does the
work of a semaphore, a priority queue, a single-flight group and a batcher, so those four are
not stacked on top of each other and kept in step by hand.

> **Status:** pre-release, version 0.0.0. Not on crates.io yet, and the API may still change.

## Quick start

```rust
use gateline::{
    Pool,
    profile::{Profile, Priority},
};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Eight things at once. The scheduler is a task on this runtime.
        let (pool, scheduler) = Pool::<(), ()>::builder(8).spawn_tokio();

        // Wait for a slot, ahead of whatever is less urgent, and work while holding it.
        let health_check = Profile::read().with_priority(Priority::Critical);
        let permit = pool.acquire(health_check).await.expect("a slot");
        drop(permit);

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

`Pool::builder` has a default for every setting and a method for the common ones; see
`Builder`. The programs in `examples/` each do one job, check their own results, and run with
`cargo run --example <name> --features tokio,tower`:

| Example | What it shows |
|---|---|
| `priority_semaphore` | A semaphore that serves the most urgent caller first, and rejects nice-to-have work. |
| `single_flight` | Three hundred callers, three cache misses, three fetches, two at a time. |
| `dataloader` | Fifty `load(id)` calls responded to by one or two queries. |
| `overload` | A tower service under overload: latency by class with and without priority, and shedding. |
| `database` | Slots as connections: shared reads, a migration that runs alone, a health check let past it. |

## What the pool decides

- **Priority.** Four levels: critical, interactive, background, best-effort. The most urgent
  work goes first, and each level has its own share of the slots. Background work is not
  starved: once it has waited the policy's starvation timeout it goes ahead of interactive work.
  Best-effort work that finds no room is rejected, not queued. A request that waits can
  be promoted.
- **Weight.** A request can weigh more than one. Each priority stops being admitted once the
  weight in flight reaches its weight limit, so a few heavy jobs do not count the same as a
  few light ones.
- **Sharing.** Identical requests, by key, coalesce into one group and read one response, in
  place and uncopied. Distinct requests to the same key batch into one group with a response
  each, capped by count and by weight. `Pool::follow` takes another ticket for a response
  already asked for.
- **Exclusion.** An exclusive job starts a drain: admission stops for all but what the policy lets
  bypass it, the work in flight drains, the job runs, and the exclusive state ends. By default
  brief critical work may bypass it, in one bypass slot.
- **Shedding.** A floor holds back everything below a priority until it is lowered again.

## Three ways to run work

| | Who runs the work | What the caller awaits | Closest familiar tool |
|---|---|---|---|
| `Pool::acquire` | the caller, under the slot it is given | a `Permit`, which gives the slot back when dropped | a semaphore permit |
| `Pool::share` | the first caller for a key, once, for everyone waiting on that key | the response: its own, or a clone of the first caller's | single-flight |
| `Pool::submit` | a runner you supply, handed each group as a `Job` | an `Outcome`: the response, read in place | a worker or connection pool with a queue in front |

Each is one call and one await. The call takes the place in line, and the await says what
came of it: a slot or a response, or that the pool rejected the work, or had no room for it
to wait. `Pool::enter` is `share` with what it resolves to taken by hand: an `Entered`, to lead
the work or to read the leader's response where it was put, uncopied.

All of them wait in one order. An acquire takes its turn by priority with everything submitted and
entered, and stops at a drain like the rest. With room and nothing waiting, it is two atomic
instructions and never reaches the scheduler. An entry that finds room, nothing waiting and
no group open for its key leads at once the same way, and an entry that finds its key in
flight joins that flight by one compare-and-swap.

## A tour

With the `tokio` feature, the scheduler is one task on the runtime:

```rust
use gateline::{
    Error, Outcome, Pool, Submission,
    profile::{Profile, Priority},
};

/// The pool carries a user's id to whoever does the work, and the length of a name back.
type Users = Pool<u64, usize>;

/// What the query would say.
fn name_len(user: u64) -> usize {
    format!("user {user}").len()
}

/// Callers asking for the same user at the same moment share one lookup.
async fn lookup(users: &Users, user: u64) -> Result<usize, Error> {
    // The same key is the same work. A key of zero is no key.
    let read = Submission::new(Profile::read(), user).with_key(user);
    // The first caller in for a key runs this once, under a slot. The rest read its response.
    users.share(read, |_slot| async move { name_len(user) }).await
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Eight slots. The scheduler is one task, and calls this with each piece of
        // submitted work once it has a slot for it. A runner does the work as a job.
        let (users, scheduler) = Pool::builder(8).spawn_tokio_with(|users: &Users, dispatch| {
            let users = users.clone();
            tokio::spawn(async move {
                let job = users.job(dispatch);
                for member in job.members() {
                    if let Some(user) = member.payload() {
                        let _ = member.respond(name_len(user));
                    }
                }
                // As the job drops, whoever has joined is told and the slot goes back.
            });
        });

        // submit: a runner does the work.
        let ticket = users.submit(Submission::new(Profile::write(), 7));
        let Outcome::Done(response) = ticket.await else {
            panic!("responded to")
        };
        assert_eq!(*response, 6);
        drop(response);

        // acquire: the caller does the work, under a slot. Critical work goes first.
        let urgent = Profile::write().with_priority(Priority::Critical);
        let permit = users.acquire(urgent).await.expect("a slot");
        assert!((1..=8).contains(&permit.slot()));
        drop(permit);

        // share: keyed work the callers run, once per key however many ask at once.
        let other = {
            let users = users.clone();
            tokio::spawn(async move { lookup(&users, 7).await })
        };
        assert_eq!(lookup(&users, 7).await, Ok(6));
        assert_eq!(other.await.unwrap(), Ok(6));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

Without tokio, `Builder::spawn_with` runs the same scheduler on a thread, and tickets, acquires
and entries are plain futures for whatever executor the caller has. The crate's front page has
that version.

## Describing work

A `Profile` is four answers about a piece of work, and a `Submission` adds what it carries
and what it may share with:

```rust
use gateline::{
    Submission,
    profile::{Access, Hold, Profile, Sharing, Priority},
};

// Four ready-made profiles.
let read = Profile::read(); // a read, brief, coalescing, interactive
let lookups = Profile::read_batched(); // a read that may share a group with other reads
let write = Profile::write(); // a write, brief, unshared, interactive
let batched = Profile::write_batched(); // a write that may share a group with others

// Or all four, checked as it is built. In a `const`, a profile whose sharing asks for more
// than its access and hold allow does not compile.
const REPORT: Profile = Profile::new(
    Access::Read,
    Hold::Long,
    Sharing::Coalesce,
    Priority::Background,
);

let submission = Submission::new(batched, "row")
    .with_key(42) // the same key is the same group
    .with_weight(3) // counts three against the weight limits
    .with_max_batch_size(16) // in a batch of at most sixteen
    .with_max_batch_weight(64); // that weighs at most sixty-four

assert_eq!(read.priority(), write.priority());
assert_eq!(lookups.access(), read.access());
assert_eq!(REPORT.priority(), Priority::Background);
assert_eq!(submission.weight, 3);

// A key that is not a number already is hashed: equal keys agree anywhere in the process.
let by_path = |path: &str| Submission::new(read, ()).with_hashed_key(path);
assert_eq!(by_path("users/7").key, by_path("users/7").key);
```

A key is all the pool knows of what the work is. Requests with equal keys are the same work to
it, and one may read another's response; keys are compared whole, so two that differ never
share. `with_key` takes a number that names the work already, a row's id. `with_hashed_key` takes
anything that hashes, a path or a tenant and a row, and keys by its hash under a key the
process draws at random: nobody outside can choose keys that collide, and two different keys
in flight together share a response once in 2^64.

The scheduler decides by a `Policy`: plain data, with a default for every field. `Pool::builder`
sets the common ones by name, and `Builder::policy` reaches the rest. It holds each
priority's share of the slots and its weight limit, the starvation timeout background work
is owed, how long after a group starts an identical request may still follow it, how long a
batch lingers to grow, and what may bypass the exclusive state.

## Behind a tower service

With the `tower` feature, `gateline::tower::AdmitLayer` puts a pool in front of a
[tower](https://docs.rs/tower) service. Each request takes a slot before the service is called
and gives it back as its response comes, which is what `tower::limit::ConcurrencyLimit` does
with a semaphore; here a closure reads from each request what it asks of the pool.

```rust
use std::convert::Infallible;

use gateline::{
    Pool,
    profile::{Profile, Priority},
    tower::AdmitLayer,
};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // Eight requests at once. A layer acquires, so the pool needs no runner.
        let (pool, scheduler) = Pool::<(), ()>::builder(8).spawn_tokio();

        // A health check goes ahead of whatever is waiting, and an upload counts for four.
        let admit = AdmitLayer::new(pool.clone(), |path: &&'static str| match *path {
            "/health" => (Profile::read().with_priority(Priority::Critical), 1),
            "/upload" => (Profile::write(), 4),
            _ => (Profile::read(), 1),
        });
        let service = ServiceBuilder::new()
            .layer(admit)
            .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });

        assert_eq!(service.oneshot("/health").await, Ok(7));

        // Shed load: nothing less urgent than interactive is admitted until this is lowered.
        pool.raise_floor(Priority::Interactive);

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

It is `Pool::acquire` and no more, so it is not a fourth way in: a request waits in the one order
everything acquired, entered and submitted waits in, and the same pool can stand behind a
service and be used by hand. A response is the service's own, or `Error::Full` if the pool
had no room for the request to wait, `Error::Rejected` if the pool rejected it, or
`Error::Service` with the service's error. The service must be `Clone`: its slot is asked for
when a request is called, since only then is it known what the request asks.

`tower::ShareLayer` is `Pool::enter` the same way, for work that is the same whoever asks.
Requests that carry the same key at once take one slot between them: the first calls the
service, and the rest are handed clones of its response.

```rust
use std::convert::Infallible;

use gateline::{Pool, Submission, profile::Profile, tower::ShareLayer};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // The pool's responses are the service's responses.
        let (pool, scheduler) = Pool::<(), usize>::builder(8).spawn_tokio();

        // The same path, asked for at the same moment, is looked up once.
        let share = ShareLayer::new(pool, |path: &&'static str| {
            Submission::from(Profile::read()).with_hashed_key(path)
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
away part way, the next request that joined calls, for a read.

## How it is built

- **No runtime inside.** The core never sleeps, spawns, or reads a clock it was not handed.
  `Scheduler::tick` does one bounded round of work and says when it next has something timed
  to do. A driver is the loop around it: `driver::spawn` on a thread, `driver::tokio::spawn`
  on a task. A test can call `tick` by hand, with a clock of its own. A driver hands the pool
  its clock too, and a caller that leads keyed work without the scheduler reads it once, to
  say when the work left for whoever may still follow it.
- **Lock-free words.** The pool's state is a handful of packed atomic words, each moved by one
  instruction: an add, an or, a swap, a compare-and-swap. The pool and the scheduler take no
  lock. One driver does: `driver::tokio::spawn_combining` keeps the scheduler behind a mutex,
  so that a caller who finds it asleep can tick in its place, and callers only ever
  `try_lock` it. Under that driver a caller also dispatches its own submission when nothing
  is left to decide, behind no lock, and its runner finishes it.
- **No allocation after `Pool::new`.** Every table is sized when the pool is made. The
  benchmarks count allocations, and every row reads zero per operation.
- **One scheduler.** One thread or task forms every group and orders whatever waits. Callers
  hand it work through lock-free rings, whoever ends a group puts it on a stack the scheduler
  takes whole, and each is woken through its own waker. A runner that ends a group nothing can
  still join finishes and wakes whoever it was sent with itself, and notifies the scheduler
  only if a slot is wanted, so a submission costs one tick and not two. A caller that leaves
  it nothing to decide, with room, nothing waiting at its priority or above and no group
  open for its key, takes its own slot, as an acquire always has, and writes its request
  into its key's word. A caller that finds its key in flight there, and may follow it by the
  policy, puts itself on the flight's list by one compare-and-swap, and the leader responds
  to it and wakes it as the work ends: no notification and no tick for either. A leader that
  finds no room keeps its flight and waits for a slot, and whoever comes meanwhile joins it
  by the word just the same. And one acquire, or one such leader, that waits with nothing
  else waiting leaves it nothing to order: whoever gives a slot back hands it that slot, if
  the scheduler would have, and a second waiter puts both in the scheduler's hands, in the
  order they came. A submission that finds no room while the scheduler sleeps notifies
  nobody: it marks its rank in the pool status, as the scheduler marks the rank of a group
  it leaves waiting, and whoever gives back a slot that rank may take notifies the scheduler
  for it. And a batch the scheduler lets linger to grow says so in its key's word, with the
  places it has left: a request for it takes a place there and notifies nobody, and the tick
  that ends the linger attaches everyone who did.
- **Responses read in place.** A runner puts a response once, and every reader holds a reference
  into that one cell. The response type need not be `Clone`.
- **No dependencies** unless a feature asks: `tokio` for tokio, and `tower` for
  `tower-layer`, `tower-service` and `pin-project-lite`.

It uses `unsafe`, for the cells that hold payloads and responses and for the waker slots. Each
block says what it relies on. The words are checked under [loom](https://github.com/tokio-rs/loom),
64 models of their interleavings; the pool and scheduler are tested tick by tick; and the
drivers are tested on real threads and on a multi-thread tokio runtime.

## What it costs

Measured on an 8-core aarch64 Linux machine with Rust 1.99.1, by the benchmarks in `benches/`.
Nanoseconds per operation, so lower is better.

Tokio tasks on four workers each take a slot, hold it across one yield, and give it back
(`cargo bench --bench workloads --features tokio,tower`, medians of seven runs). Each way in is read
against the crates a user would reach for in its place, and against what one would build from
tokio's semaphore:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| the loop with nothing in it | 263 | 140 | 52 | 52 |
| **A slot to work under** | | | | |
| `tokio::sync::Semaphore` | 302 | 325 | 185 | 528 |
| `async_lock::Semaphore` | 283 | 318 | 219 | 214 |
| `asyncband::semaphore::Semaphore` | 292 | 328 | 190 | 626 |
| `saa::Semaphore` | 314 | 40,233 | 97 | 8,526 |
| `Pool::acquire` | 298 | 349 | 67 | 348 |
| `Pool::acquire`, combining driver | 308 | 347 | 67 | 359 |
| **The same, as a tower layer round a service** | | | | |
| `tower::limit::ConcurrencyLimit` | 292 | 355 | 212 | 585 |
| `gateline::tower::Admit` | 327 | 368 | 85 | 375 |
| `gateline::tower::Admit`, combining driver | 319 | 374 | 85 | 383 |
| **Keyed work, run once for everyone who asks** | | | | |
| a tokio semaphore, and a map of keys in flight behind a mutex | 379 | 417 | 454 | 724 |
| the same, the map in sixty-four parts | 376 | 405 | 207 | 667 |
| `asyncband`'s semaphore and its single-flight `Group` | 373 | 424 | 439 | 866 |
| `Pool::enter` | 371 | 422 | 109 | 402 |
| `Pool::enter`, combining driver | 372 | 418 | 109 | 427 |
| `gateline::tower::Share` | 396 | 444 | 123 | 437 |
| `gateline::tower::Share`, combining driver | 400 | 428 | 123 | 462 |
| **The same, two tasks to each key** | | | | |
| a tokio semaphore, and a map of keys in flight behind a mutex | 373 | 239 | 350 | 339 |
| the same, the map in sixty-four parts | 369 | 233 | 102 | 272 |
| `asyncband`'s semaphore and its single-flight `Group` | 368 | 246 | 294 | 389 |
| `Pool::enter` | 366 | 236 | 76 | 312 |
| `Pool::enter`, combining driver | 374 | 248 | 77 | 324 |
| **Work a runner performs** | | | | |
| a tokio permit, a spawned task, and its response through a oneshot | 450 | 374 | 283 | 800 |
| the same, its response through the task's handle | 475 | 536 | 266 | 587 |
| `Pool::submit` | 569 | 475 | 784 | 580 |
| `Pool::submit`, combining driver | 412 | 468 | 263 | 630 |
| **Batched reads: a group key, and an id for each task** | | | | |
| a tokio permit, a channel into one task that takes what waits as one batch, a oneshot back | 522 | 461 | 609 | 403 |
| `dataloader`'s `Loader` | 3,379 | 1,918 | 1,017 | 1,011 |
| `Pool::submit` | 569 | 492 | 525 | 388 |
| `Pool::submit`, combining driver | 530 | 535 | 526 | 385 |
| **The same, each batch lingering until every task has joined, or a millisecond** | | | | |
| the channel and its task, waiting for every task | 514 | 398 | 212 | 221 |
| `dataloader`'s `Loader`, its batch as large as the tasks | 576 | 1,061 | 1,041 | 1,038 |
| `Pool::submit`, `Policy::batch_linger` a millisecond | 582 | 459 | 230 | 234 |
| `Pool::submit`, the same, combining driver | 538 | 493 | 239 | 240 |

- With one task, every row is mostly the task's own yield: the loop with nothing in it
  reads 263 ns.
- With a slot for every task, an acquire and an entry never meet the scheduler. An acquire is 67
  ns; `saa`'s semaphore, which is one word too, is 97, and the others 185 to 219. An entry
  is 109 against 207 to 454.
- With a slot for every task, a submission under the combining driver never meets it
  either: its caller takes the slot and calls the dispatch closure itself, and its runner is
  spawned on the caller's own worker. 263 ns, where a permit and a spawned task cost 266 to
  283. Under the task driver, whose dispatch runs in the task alone, it is 784.
- With four slots for sixteen tasks, most requests queue. An acquire is 348 to 359 ns against 528
  for tokio's semaphore and 626 for `asyncband`'s, which hand a permit to whoever has waited
  longest as the pool does; an entry 402 to 427 against 667 to 866; and a submission 580 to
  630 against 587 to 800. A submission that finds no room while the scheduler sleeps
  notifies nobody, and its runner finishes and wakes it, so it costs one tick, not three.
- With two tasks for one slot, the acquire that waits is all that waits, and whoever gives the
  slot back hands it on with no tick of the scheduler: 347 to 349 ns, where the semaphores
  read 318 to 328. So does the scheduler, of an acquire it finds to be the sole waiter, so a
  pool with one waiter at a time comes to rest there. An entry for a key is handed its slot
  the same way, as the leader of its key's flight: 418 to 422 ns, where what is built on a
  semaphore for a key reads 405 to 424. Every row of this column is one of two numbers, 35
  to 70 ns apart, by a state of the runtime's that a run is in or is not, and its median is
  the one more of the seven runs were in: `benches/study/` has it.
- With two tasks to each key, a caller that finds its key in flight joins it in the key's
  own word and waits for the response, with no tick of the scheduler. With a slot for every
  task the pool reads 76 to 77 ns where the others read 102 to 350; with one task or two for
  one slot it is level with them; with four slots for sixteen it reads 312 to 324: ahead of
  the map behind one mutex, 339, and of `asyncband`, 389, and behind the map in sixty-four
  parts, 272. With four tasks to a key it reads 157 in both of those columns against 181
  and more, and with all sixteen on one key 134 against 144. `benches/study/` has those
  rows and what is not built.
- Batched reads, with a batch formed while its group waits for a slot: with sixteen tasks
  the pool reads 525 to 526 and 385 to 388 against 609 and 403 for the channel and its
  task, and it is ahead of `dataloader`'s loader in every column; that loader runs one
  batch at a time behind a lock, and yields ten times before each. With one task or two, a
  batch of one or two is a group sent by a tick: 530 to 569 and 492 to 535 against 522 and
  461. Lingering until full, with sixteen tasks the pool reads 230 to 240 against 212 to 221 for
  the channel, and with one task or two 538 to 582 and 459 to 493 against 514 and 398: a
  member takes a place in a lingering batch with one compare-and-swap and notifies nobody, and is
  still pushed, and attached by the tick that sends the batch off. Against the loader told to
  run a batch as large as the tasks it is ahead in every column but one task, where the two
  are level, 582 against 576.
- As a tower layer the pool costs an acquire and one count on its handle: 85 ns with a slot for
  every task against 212 for tower's own limit, 368 to 374 against 355 with two tasks for one
  slot, and 375 to 383 against 585 with four slots for sixteen. A call shared by key costs an
  entry and a clone of the response: 123, and 437 to 462.
- `Pool::share` is an entry with what it resolves to taken for the caller and the response
  cloned out, and is not in the table. In a later sitting of seven runs, with sixteen tasks,
  it read 119 ns where `Pool::enter` read 111 with a slot for every task, and 429 where it
  read 403 with four slots; with two tasks to each key, 84 against 82 and 351 against 324.
- `async_lock::Semaphore` reads 214 ns with four slots for sixteen tasks because it hands
  nothing over: a permit given back goes to whoever asks next, and 95 acquires in 100 find one
  free at once, with twelve tasks waiting. With two tasks for one slot, one task takes the
  permit for all its 20,000 operations while the other waits; in every other row here the two
  end together.
- `saa::Semaphore` reads 40,233 ns with two tasks for one slot, and 8,526 with four slots
  for sixteen tasks. A waiter of its spins for a fixed time before it sleeps, which suits a
  permit held for nanoseconds and not one held across a yield: on one worker every acquire
  that waits costs about 45,000 ns.

The crates are there for scale: none of them orders anything by priority, and only
`asyncband`'s group and `dataloader` share anything. They are tokio 1.54.1, async-lock 3.5.0,
asyncband 0.7.4, saa 5.6.4, tower 0.5.3 and dataloader 0.18.0, and all but tokio are compiled
only into a build made with `--cfg gateline_baselines`, which
`benches/study/variants.py --runs 7 --features tokio,tower baselines=gateline_baselines`
makes and runs; the table is from that build, in one sitting. Read small differences with
care. The first two columns move from run to run: over those seven runs the loop with
nothing in it read between 240 and 284 ns with one task. And the semaphore's row, which has
none of this crate's code in it, read 185 ns at sixteen tasks and, as the same row later in
the same runs, 217. `benches/study/` has where the time goes, cell by cell, and the scripts
that compare two trees.

The parts, on their own (`cargo bench --bench primitives --features internals`):

| | ns |
|---|---:|
| `AtomicU64::fetch_add`, one thread, for scale | 1.6 |
| take a slot from the pool status and give it back | 3.2 |
| claim an index and release it | 3.4 |
| push to a ring and pop it | 3.7 |
| take a permit with room and give it back | 9.8 |
| follow a request already in flight, on one thread that also schedules | 21 |
| submit a request, schedule it, complete it, on one thread | 48 |
| queue for a permit, be granted the slot by a tick, give it back, on one thread | 84 |
| submit, schedule, complete, from one caller's thread to a scheduler thread and back | 370 |
| the same with four callers, per request | 170 |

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

The toolchain is pinned in `rust-toolchain.toml`, and the edition is 2024. The oldest Rust
it builds and passes its tests with is 1.95, which `Cargo.toml` declares and CI checks, with
the loom models, the unit tests under Miri, and the tests on x86-64 and aarch64.

```sh
cargo test --features tokio,tower,internals
cargo test --release --features tokio,tower,internals   # three tests pin exact words in release
RUSTFLAGS="--cfg loom" cargo test --lib loom_           # the models; about thirteen minutes
cargo +nightly miri test --lib                          # the unit tests under Miri; two minutes
cargo clippy --all-targets --features tokio,tower,internals -- -D warnings
cargo +nightly fmt                                      # rustfmt.toml uses unstable options
```

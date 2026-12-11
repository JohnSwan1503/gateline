# gateline

Unified concurrency control for Rust services: priority & weighted admission, single-flight coalescing, request batching, exclusive drains, and load shedding. These features and more interoperate with a zero-allocation scheduler that's faster than `tokio::sync::Semaphore`

> **Status:** pre-release, version 0.0.0. Not on crates.io yet, and the API may still change.

## Why one pool instead of four crates?

Services sitting in front of a bounded resource (a database connection pool, an upstream API, an inference worker, a storage engine) usually stack a concurrency limit, a single-flight map, a DataLoader batcher, an RwLock for migrations, and an ad-hoc shedding flag.

Those pieces potentially fight each other under load:

- A FIFO `ConcurrencyLimit` stalls health checks and user traffic behind background jobs until the orchestrator kills a healthy instance.
- Single-flight outside the semaphore ignores pool pressure, weights, and priority.
- An `RwLock` drain for a schema migration or index rebuild blocks health checks too.
- A batcher beside a connection pool does not necessarily coordinate with priority queues or drains.

`gateline` puts all of them behind one admission order over a fixed number of slots. `examples/overload.rs` shows the difference directly. A service that can do four things at once is flooded with background reports while eight users load pages and a health check runs every ten milliseconds:

| | Health check p99 | Page p99 | Pages served | Reports run | Reports turned away |
|---|---|---|---|---|---|
| Every request alike | 46 ms | 47 ms | 95 | 682 | 0 |
| By priority | 7 ms | 11 ms | 327 | 320 | 0 |
| By priority, shedding reports | 7 ms | 7 ms | 320 | 0 | 4,608 |

One run of `cargo run --release --example overload --features tokio,tower`.

The first row is what a plain concurrency limit does. The other two differ from it only in what each request tells the pool about itself.

## Using it

```toml
[dependencies]
gateline = { git = "https://github.com/JohnSwan1503/gateline", features = ["tokio"] }
```

| Feature | What it adds |
|---|---|
| `tokio` | Runs the scheduler as a tokio task. Without it the scheduler runs on a thread, and the futures work on any executor. |
| `tower` | `AdmitLayer` and `ShareLayer`, for any tower service. |
| `metrics` | `Pool::metrics`: what waits, and how much was shared, batched, rejected and turned away. Off by default, and then the pool counts nothing. |

The crate has no dependencies unless a feature asks for them.

## What it looks like

```rust
use gateline::{DynamicPool, Submission, profile::Profile};

fn main() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        // Eight slots, for eight connections. The scheduler is a task on the runtime.
        let (pool, scheduler) = DynamicPool::builder(8).spawn_tokio();

        // A permit, as from a semaphore, except that the most urgent caller goes first.
        let permit = pool.acquire(Profile::interactive()).await.expect("a slot");
        drop(permit);

        // Single-flight: asked twice at once, the query runs once and both read the answer.
        let count = || {
            let asked = Submission::from(Profile::read()).with_hashed_key("count of orders");
            pool.share(asked, |_slot| async { 1_204_u64 })
        };
        let (first, second) = (count(), count());
        assert_eq!((first.await, second.await), (Ok(1_204), Ok(1_204)));

        // A dataloader: each caller asks for one author, and lookups that come together
        // are answered by one query.
        let author = |id: u64| {
            let asked = Submission::new(Profile::read_batched(), id).with_hashed_key("authors");
            pool.batch(asked, async |_slot, batch| {
                // `batch.payloads()` is every id asked for: one `WHERE id IN (...)`.
                batch.respond_each(|id| format!("author {id}"));
            })
        };
        let (seven, eight) = (author(7), author(8));
        assert_eq!(seven.await.as_deref(), Ok("author 7"));
        assert_eq!(eight.await.as_deref(), Ok("author 8"));

        // A migration gets the pool to itself. A health check is still let through.
        let migration = pool.acquire(Profile::exclusive()).await.expect("the pool to itself");
        let health = pool.acquire(Profile::critical()).await.expect("a slot kept for this");
        drop((health, migration));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

All four wait for the same eight slots in one order: by priority, then by arrival. Background work is not starved; after a timeout it goes ahead. When the service is overloaded, `pool.shed_below(Priority::Interactive)` turns less urgent work away at the door instead of queueing it.

Behind a tower service the pool goes where `ConcurrencyLimitLayer` would:

```rust
use std::convert::Infallible;

use gateline::{Pool, profile::Profile, tower::AdmitLayer};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (pool, scheduler) = Pool::slots(8).spawn_tokio();

        // The closure says how urgent each request is.
        let admit = AdmitLayer::new(pool, |path: &&'static str| match *path {
            "/health" => Profile::critical(),
            "/report" => Profile::background(),
            _ => Profile::interactive(),
        });
        let service = ServiceBuilder::new()
            .layer(admit)
            .service_fn(|path: &'static str| async move { Ok::<_, Infallible>(path.len()) });
        assert_eq!(service.oneshot("/health").await, Ok(7));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

`ShareLayer` does the same for single-flight: requests with the same key at the same moment make one call.

## What it costs

Measured against the crates gateline can stand in for, by the benches in [`compare/`](compare). Every row of a table runs the same loop. Times are nanoseconds for one operation, the median of seven rounds, and lower is better. The fastest in each row is in bold.

The numbers are from one 8-core Arm laptop and will differ on yours. The ratios are what to read.

### As a semaphore

`Pool::acquire` beside four semaphores: a permit taken and given back.

| | gateline | tokio | async-lock | asyncband | saa |
|---|---|---|---|---|---|
| One thread | **3.7** | 8.8 | 7.7 | 7.2 | 19.1 |
| 4 threads, permits to spare | **95** | 388 | 210 | 201 | 250 |
| 8 threads, permits to spare | **195** | 734 | 587 | 454 | 567 |
| 16 tasks, 16 permits | **12** | 153 | 168 | 140 | 59 |
| 16 tasks, 4 permits | 281 | 488 | **153** | 549 | 8,566 |
| 2 tasks, 1 permit | 193 | 196 | 202 | 195 | 39,497 |

The task rows hold the permit across one yield, and show what the semaphore adds to the same loop with no semaphore in it.

gateline is not ahead in two of them:

- **16 tasks on 4 permits:** async-lock is 1.8 times faster. Once more than one task waits, gateline hands every slot over through its scheduler. That is the first cost listed in [what is left to do](benches/study/README.md).
- **2 tasks on 1 permit:** gateline, tokio, async-lock and asyncband are level. Waking the other task is what costs.

### As tower layers

What a layer adds to a call of the service behind it.

| A concurrency limit | gateline `Admit` | tower `ConcurrencyLimit` | tower-resilience `Bulkhead` |
|---|---|---|---|
| One caller | **5.4** | 6.8 | 89 |
| 16 tasks, 16 slots | **30** | 193 | 232 |
| 16 tasks, 4 slots | **317** | 568 | 718 |

| Single-flight | gateline `Share` | tower-resilience `Bulkhead` and `Coalesce` |
|---|---|---|
| One caller | **40** | 133 |
| 16 tasks, 16 slots | **71** | 758 |
| 16 tasks, 4 slots | **383** | 846 |

A whole tower-resilience stack, built up a layer at a time, and the same stack with gateline's layer where the bulkhead was. The last row puts `Share` in place of both the bulkhead and the coalescing. 16 tasks, 16 slots:

| The stack | tower-resilience throughout | gateline in the limit's place |
|---|---|---|
| Bulkhead | 212 | **34** |
| and a circuit breaker | 618 | **344** |
| and a time limiter | 976 | **643** |
| and a rate limiter | 1,255 | **856** |
| and coalescing | 1,587 | **975** |

With one caller the same five stacks add 90 to 519 ns, against 5.5 to 300. With 4 slots for 16 tasks most calls wait: the bulkhead alone adds 720 ns against gateline's 324, the stacks with a circuit breaker in them are level (790 against 786), and with coalescing gateline is ahead again (1,676 against 1,324).

### As a dataloader

`Pool::batch` beside the `dataloader` crate: lookups asked for one at a time and answered by one query for many. In brackets, how many lookups a query answered.

| | gateline `Pool::batch` | `dataloader::Loader` |
|---|---|---|
| One task | **507** (1.0) | 3,482 (1.0) |
| 16 tasks, as they come | **253** (8.0) | 1,008 (15.2) |
| 64 tasks, as they come | **289** (28.9) | 1,066 (54.2) |
| 16 tasks, full batches | **387** (16.0) | 1,064 (13.9) |
| 64 tasks, full batches | **359** (64.0) | 1,080 (44.5) |

As they come, the loader's batches are about twice the size of gateline's: it waits ten yields for more lookups before it runs a query, and gateline runs one as soon as its slot is free. If your query is the expensive part, that matters more than the times here. A batch size and `batch_linger` tell gateline to wait too, which is the two full batches rows.

To run these yourself, see [benches/README.md](benches/README.md).

## More

| Example | What it shows |
|---|---|
| `priority_semaphore` | A semaphore that serves the most urgent caller first. |
| `single_flight` | Three hundred callers, three cache misses, three fetches. |
| `dataloader` | Fifty `load(id)` calls answered by one or two queries. |
| `overload` | The table above. |
| `database` | Slots as connections: shared reads, batched lookups, a migration that runs alone. |

Run one with `cargo run --example <name> --features tokio,tower`.

- [ARCHITECTURE.md](ARCHITECTURE.md): how it is built, and how it is checked.
- [benches/README.md](benches/README.md): how to run the benchmarks and read their tables.
- [benches/study/README.md](benches/study/README.md): what is known to be unfinished.

The oldest Rust it builds with is 1.95. Before sending a change:

```sh
cargo test --features tokio,tower,internals,metrics
cargo clippy --all-targets --features tokio,tower,internals,metrics -- -D warnings
cargo +nightly fmt --all
```

CI also runs the loom models and the tests under Miri; `.github/workflows/ci.yml` has the commands.

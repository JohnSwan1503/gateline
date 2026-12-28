# gateline

[![CI](https://img.shields.io/github/actions/workflow/status/JohnSwan1503/gateline/ci.yml?branch=main&label=CI)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/gateline)](https://crates.io/crates/gateline)
[![docs.rs](https://img.shields.io/docsrs/gateline)](https://docs.rs/gateline)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2FJohnSwan1503%2Fgateline%2Fmain%2FCargo.toml&query=%24.package.rust-version&label=MSRV&color=blue)](https://github.com/JohnSwan1503/gateline/blob/main/Cargo.toml)
[![Miri](https://img.shields.io/github/check-runs/JohnSwan1503/gateline/main?nameFilter=miri&label=Miri)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![loom](https://img.shields.io/github/check-runs/JohnSwan1503/gateline/main?nameFilter=loom&label=loom)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-MIT-blue)](https://github.com/JohnSwan1503/gateline/blob/main/LICENSE)

Unified concurrency control for Rust services: priority & weighted admission, single-flight coalescing, request batching, exclusive drains, and load shedding. These features and more interoperate with a zero-allocation scheduler that's faster than `tokio::sync::Semaphore`

> **Status:** version 0.2.1. Pre-1.0, so the API may still change. [CHANGELOG.md](CHANGELOG.md) says what changed in each version.

## Why one pool instead of four crates?

Services sitting in front of a bounded resource (a database connection pool, an upstream API, an inference worker, a storage engine) usually stack a concurrency limit, a single-flight map, a DataLoader batcher, an RwLock for migrations, and an ad-hoc shedding flag.

Those pieces potentially fight each other under load:

- A FIFO `ConcurrencyLimit` stalls health checks and user traffic behind background jobs until the orchestrator kills a healthy instance.
- Single-flight outside the semaphore ignores pool pressure, weights, and priority.
- An `RwLock` drain for a schema migration or index rebuild blocks health checks too.
- A batcher beside a connection pool does not necessarily coordinate with priority queues or drains.

`gateline` puts all of them behind one admission order over a fixed number of slots. `examples/overload.rs` shows the difference directly. A service with 4 slots is flooded with background reports while 8 users load pages and a health check runs every 10 ms:

| | Health check p99 | Page p99 | Pages served | Reports run | Reports shed |
|---|---|---|---|---|---|
| FIFO | 46 ms | 47 ms | 95 | 682 | 0 |
| Priority | 7 ms | 11 ms | 327 | 320 | 0 |
| Priority + shedding | 7 ms | 7 ms | 320 | 0 | 4,608 |

From one run of `cargo run --release --example overload --features tokio,tower`.

The FIFO row is what a plain `ConcurrencyLimit` does. The second row gives each request a priority. The third also sheds background work instead of queueing it.

## When to reach for it

When different kinds of work share one bounded resource, and the rules about who gets it next would otherwise live in separate pieces that know nothing of each other.

| When | Use | |
|---|---|---|
| Health checks and user requests must not wait behind background work | a `Profile` for each kind of work | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#priorities-in-a-tower-stack) |
| The service gets more load than it can serve | `Pool::shed_below` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#priorities-in-a-tower-stack) |
| Many callers ask for the same thing at once, as after a cache miss | `Pool::share` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#single-flight) |
| A request makes many single lookups | `Pool::batch` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#batching) |
| A migration or a rebuild needs the resource to itself, and health checks must pass | `Profile::exclusive` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#an-exclusive-job) |
| Some requests cost far more than others | `Pool::acquire_weighted` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#weights) |
| A semaphore or a concurrency limit shows in a profile | `Pool::acquire` | [recipe](https://docs.rs/gateline/latest/gateline/recipes/index.html#a-limit) |

Reach for something else when:

- **The limit is a rate**, so many a second: a pool bounds how much runs at once. A rate limiter, such as `governor`, does the other.
- **A result should outlive its run.** Sharing covers the callers that ask while a run is in flight. A cache, such as `moka`, covers the ones that ask later, and the two go together.
- **The resource needs looking after**: opened, checked, recycled. A pool counts slots and holds nothing, so it goes in front of a connection pool and does not replace one.
- **One caller needs several permits at once**, as of `acquire_many`. A caller takes one slot; a weight says what its work costs, and does not take more slots.
- **Nothing may run in the background.** A pool gives out slots while its scheduler runs, on a thread or a task.
- **The limit spans processes**, or is past 65,535: a pool is in one process, and counts in sixteen bits.

## Install

```toml
[dependencies]
gateline = { version = "0.2", features = ["tokio"] }
```

| Feature | Adds |
|---|---|
| `tokio` | Runs the scheduler as a tokio task. Without it, the scheduler runs on its own thread and the futures work on any executor. |
| `tower` | `AdmitLayer` and `ShareLayer` for any tower service. |
| `metrics` | `Pool::metrics`: queue depth by priority, plus coalesced, batched, rejected, and full counts. Off by default, and without it the pool keeps no counters. |

No dependencies unless a feature is enabled.

## Usage

```rust
use gateline::{DynamicPool, Submission, profile::Profile};

fn main() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        // 8 slots for 8 connections. The scheduler runs as a tokio task.
        let (pool, scheduler) = DynamicPool::builder(8).spawn_tokio();

        // A permit, like a semaphore's, but the highest-priority waiter goes first.
        let permit = pool.acquire(Profile::interactive()).await.expect("a slot");
        drop(permit);

        // Single-flight: two concurrent callers, one query, both get the result.
        let count = || {
            let asked = Submission::from(Profile::read()).with_hashed_key("count of orders");
            pool.share(asked, |_slot| async { 1_204_u64 })
        };
        let (first, second) = (count(), count());
        assert_eq!((first.await, second.await), (Ok(1_204), Ok(1_204)));

        // DataLoader: each caller loads one author, and concurrent lookups are batched
        // into one query.
        let author = |id: u64| {
            let asked = Submission::new(Profile::read_batched(), id).with_hashed_key("authors");
            pool.batch(asked, async |_slot, batch| {
                // `batch.payloads()` has every requested id: one `WHERE id IN (...)`.
                batch.respond_each(|id| format!("author {id}"));
            })
        };
        let (seven, eight) = (author(7), author(8));
        assert_eq!(seven.await.as_deref(), Ok("author 7"));
        assert_eq!(eight.await.as_deref(), Ok("author 8"));

        // A migration takes the whole pool. Health checks still get through.
        let migration = pool.acquire(Profile::exclusive()).await.expect("the pool to itself");
        let health = pool.acquire(Profile::critical()).await.expect("a slot kept for this");
        drop((health, migration));

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}
```

All four share the same 8 slots and one queue order: priority first, then FIFO. Background work cannot starve: after a timeout it is promoted. Under overload, `pool.shed_below(Priority::Interactive)` rejects lower-priority work immediately instead of queueing it.

Stopping the scheduler closes the pool. Whoever is waiting is told so (`Error::Closed`), and so is whoever asks afterwards; work that already holds a slot finishes as usual. The same happens if the scheduler's runtime shuts down or its dispatch panics, so no caller is left waiting on a scheduler that is gone.

In a tower stack, `AdmitLayer` replaces `ConcurrencyLimitLayer`:

```rust
use std::convert::Infallible;

use gateline::{Pool, profile::Profile, tower::AdmitLayer};
use tower::{ServiceBuilder, ServiceExt};

fn main() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (pool, scheduler) = Pool::slots(8).spawn_tokio();

        // The closure picks a profile for each request.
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

`ShareLayer` does the same for single-flight: concurrent requests with the same key make one call.

## Benchmarks

`gateline` vs the crates it replaces, from the benches in [`compare/`](compare). Each row is one workload, run the same way for every crate. Numbers are ns/op, lower is better: a run of a bench reports the median of 7 rounds, and each number here is the median of three runs. Fastest in each row is in bold.

Measured in an 8-core Linux VM on one Arm laptop. Absolute numbers will vary by machine, so compare the ratios.

The numbers are built with `-C target-feature=+lse`, which this repository's `.cargo/config.toml` sets on Arm Linux. A crate that depends on `gateline` does not inherit that file. Without the flag every atomic operation there is a function call: the 1-thread row reads 4.8 for `gateline`, and the other semaphore rows stay within run-to-run noise.

### Semaphores

`Pool::acquire` vs four semaphores. One op is one acquire + release.

| | gateline | tokio | async-lock | asyncband | saa |
|---|---|---|---|---|---|
| 1 thread | **4.5** | 8.9 | 7.9 | 7.3 | 19.4 |
| 4 threads, uncontended | **97** | 187 | 201 | 194 | 250 |
| 8 threads, uncontended | **200** | 463 | 557 | 391 | 557 |
| 16 tasks, 16 permits | **14** | 145 | 153 | 135 | 56 |
| 16 tasks, 4 permits | **142** | 475 | 161 | 529 | 8,705 |
| 2 tasks, 1 permit | 168 | 185 | 177 | 180 | 37,955 |

The task rows hold the permit across one yield and show overhead vs the same loop with no semaphore.

Two of them are close:

- **16 tasks, 4 permits:** async-lock is 13% behind, and in some runs the two rows' ranges overlap. Whoever gives a slot back hands it to the next waiter in line, with no scheduler tick in between.
- **2 tasks, 1 permit:** `gateline`, tokio, async-lock, and asyncband are tied. The cost is the task wake-up, not the semaphore.

### Tower layers

Overhead per call vs the bare service.

| Concurrency limit | gateline `Admit` | tower `ConcurrencyLimit` | tower-resilience `Bulkhead` |
|---|---|---|---|
| 1 caller | **5.7** | 7.1 | 95 |
| 16 tasks, 16 slots | **34** | 168 | 202 |
| 16 tasks, 4 slots | **151** | 516 | 686 |

| Single-flight | gateline `Share` | tower-resilience `Bulkhead` + `Coalesce` |
|---|---|---|
| 1 caller | **42** | 142 |
| 16 tasks, 16 slots | **73** | 761 |
| 16 tasks, 4 slots | **372** | 869 |

A whole tower-resilience stack vs the same stack with gateline's layer where the bulkhead was. The last row puts `Share` in place of both the bulkhead and the coalescing. 16 tasks, 16 slots:

| Stack | tower-resilience | gateline |
|---|---|---|
| Bulkhead | 215 | **37** |
| and a circuit breaker | 582 | **322** |
| and a time limiter | 910 | **611** |
| and a rate limiter | 1,145 | **805** |
| and coalescing | 1,480 | **925** |

With 1 caller, the same five stacks add 95 to 513 ns vs 5.8 to 322. With 16 tasks on 4 slots most calls wait: the bulkhead alone adds 680 ns vs 153, with a circuit breaker it is 774 vs 461, and with all five layers 1,599 vs 1,306.

### DataLoader

`Pool::batch` vs the `dataloader` crate: single lookups batched into one query. Lookups per query in parentheses.

| | gateline `Pool::batch` | `dataloader::Loader` |
|---|---|---|
| 1 task | **536** (1.0) | 3,200 (1.0) |
| 16 tasks, default | **258** (8.0) | 1,017 (15.2) |
| 64 tasks, default | **288** (28.9) | 1,042 (54.1) |
| 16 tasks, full batches | **385** (16.0) | 1,037 (13.8) |
| 64 tasks, full batches | **359** (64.0) | 1,090 (44.6) |

With default settings the loader's batches are about 2x the size of `gateline`'s: it waits 10 yields for more lookups before running a query, while `gateline` runs one as soon as its slot is free. If the query is the expensive part, batch size matters more than these timings. A max batch size and `batch_linger` make `gateline` wait too, which is the two full-batch rows.

See [benches/README.md](benches/README.md) to run them yourself.

## Examples

| Example | Shows |
|---|---|
| `priority_semaphore` | A semaphore that serves the highest-priority waiter first. |
| `single_flight` | 300 callers, 3 cache misses, 3 fetches. |
| `dataloader` | 50 `load(id)` calls answered by one or two queries. |
| `overload` | The table above. |
| `database` | Slots as connections: shared reads, batched lookups, an exclusive migration. |

Run one with `cargo run --example <name> --features tokio,tower`.

## Docs

- [Recipes](https://docs.rs/gateline/latest/gateline/recipes/index.html): a short program for each thing a pool is reached for.
- [Performance](https://docs.rs/gateline/latest/gateline/performance/index.html): what a profile or a dashboard shows, why, and what to change.
- [ARCHITECTURE.md](ARCHITECTURE.md): how it is built and tested.
- [CHANGELOG.md](CHANGELOG.md): what changed in each version.
- [benches/README.md](benches/README.md): running the benchmarks and reading their output.
- [benches/study/README.md](benches/study/README.md): known gaps and TODOs.

## Development

MSRV is 1.95. Before opening a PR:

```sh
cargo test --features tokio,tower,internals,metrics
cargo clippy --all-targets --features tokio,tower,internals,metrics -- -D warnings
cargo +nightly fmt --all
```

CI also runs the loom models and the tests under Miri. See `.github/workflows/ci.yml` for the commands.

## License

MIT. See [LICENSE](LICENSE).

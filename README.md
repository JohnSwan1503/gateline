# gateline

[![CI](https://img.shields.io/github/actions/workflow/status/JohnSwan1503/gateline/ci.yml?branch=main&label=CI)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/gateline)](https://crates.io/crates/gateline)
[![docs.rs](https://img.shields.io/docsrs/gateline)](https://docs.rs/gateline)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2FJohnSwan1503%2Fgateline%2Fmain%2FCargo.toml&query=%24.package.rust-version&label=MSRV&color=blue)](https://github.com/JohnSwan1503/gateline/blob/main/Cargo.toml)
[![Miri](https://img.shields.io/github/check-runs/JohnSwan1503/gateline/main?nameFilter=miri&label=Miri)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![loom](https://img.shields.io/github/check-runs/JohnSwan1503/gateline/main?nameFilter=loom&label=loom)](https://github.com/JohnSwan1503/gateline/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-MIT-blue)](https://github.com/JohnSwan1503/gateline/blob/main/LICENSE)

Unified concurrency control for Rust services: priority & weighted admission, single-flight coalescing, request batching, exclusive drains, and load shedding. These features and more interoperate with a zero-allocation scheduler that's faster than `tokio::sync::Semaphore`.

> **Status:** version 0.1.0. Pre-1.0, so the API may still change.

## Why one pool instead of four crates?

Services sitting in front of a bounded resource (a database connection pool, an upstream API, an inference worker, a storage engine) usually stack a concurrency limit, a single-flight map, a DataLoader batcher, an RwLock for migrations, and an ad-hoc shedding flag.

Those pieces fight each other under load:

- A FIFO `ConcurrencyLimit` stalls health checks and user traffic behind background jobs until the orchestrator kills a healthy instance.
- Single-flight outside the semaphore ignores pool pressure, weights, and priority.
- An `RwLock` drain for a schema migration or index rebuild blocks health checks too.
- A batcher beside a connection pool does not coordinate with priority queues or drains.

`gateline` puts all of them behind one admission order over a fixed number of slots. `examples/overload.rs` shows the difference directly. A service with 4 slots is flooded with background reports while 8 users load pages and a health check runs every 10 ms:

| | Health check p99 | Page p99 | Pages served | Reports run | Reports shed |
|---|---|---|---|---|---|
| FIFO | 46 ms | 47 ms | 95 | 682 | 0 |
| Priority | 7 ms | 11 ms | 327 | 320 | 0 |
| Priority + shedding | 7 ms | 7 ms | 320 | 0 | 4,608 |

From one run of `cargo run --release --example overload --features tokio,tower`.

The FIFO row is what a plain `ConcurrencyLimit` does. The second row gives each request a priority. The third also sheds background work instead of queueing it.

## Install

```toml
[dependencies]
gateline = { version = "0.1", features = ["tokio"] }
```

| Feature | Adds |
|---|---|
| `tokio` | Runs the scheduler as a tokio task. Without it, the scheduler runs on its own thread and the futures work on any executor. |
| `tower` | `AdmitLayer` and `ShareLayer` for any tower service. |
| `metrics` | `Pool::metrics`: queue depth by priority, plus coalesced, batched, rejected, and full counts. Off by default, and without it the pool keeps no counters. |

No dependencies unless a feature is enabled.

## Usage

```rust
use std::time::Duration;

use gateline::{DynamicPool, Submission, profile::Profile};

fn main() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        // 8 slots for 8 connections. The scheduler runs as a tokio task.
        let (pool, scheduler) = DynamicPool::builder(8)
            .batch_linger(Duration::from_millis(1))
            .spawn_tokio();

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

`gateline` vs the crates it replaces, from the benches in [`compare/`](compare). Each row is one workload, run the same way for every crate. Numbers are ns/op, median of 7 rounds, lower is better. Fastest in each row is in bold.

Measured on one 8-core Arm laptop. Absolute numbers will vary by machine, so compare the ratios.

### Semaphores

`Pool::acquire` vs four semaphores. One op is one acquire + release.

| | gateline | tokio | async-lock | asyncband | saa |
|---|---|---|---|---|---|
| 1 thread | **3.7** | 8.8 | 7.7 | 7.2 | 19.1 |
| 4 threads, uncontended | **95** | 388 | 210 | 201 | 250 |
| 8 threads, uncontended | **195** | 734 | 587 | 454 | 567 |
| 16 tasks, 16 permits | **12** | 153 | 168 | 140 | 59 |
| 16 tasks, 4 permits | 281 | 488 | **153** | 549 | 8,566 |
| 2 tasks, 1 permit | 193 | 196 | 202 | 195 | 39,497 |

The task rows hold the permit across one yield and show overhead vs the same loop with no semaphore. `tokio::sync::Semaphore` participates in Tokio's cooperative task budget (`coop`), which accounts for part of its uncontended cost; `gateline` permits do not consume cooperative budget.

`gateline` is not ahead in two of them:

- **16 tasks, 4 permits:** async-lock is 1.8x faster. With more than one waiter, every slot handoff goes through the scheduler. That is the top performance item in the [TODO list](benches/study/README.md).
- **2 tasks, 1 permit:** `gateline`, tokio, async-lock, and asyncband are tied. The cost is the task wake-up, not the semaphore.

### Tower layers

Overhead per call vs the bare service.

| Concurrency limit | gateline `Admit` | tower `ConcurrencyLimit` | tower-resilience `Bulkhead` |
|---|---|---|---|
| 1 caller | **5.4** | 6.8 | 89 |
| 16 tasks, 16 slots | **30** | 193 | 232 |
| 16 tasks, 4 slots | **317** | 568 | 718 |

| Single-flight (distinct keys) | gateline `Share` | tower-resilience `Bulkhead` + `Coalesce` |
|---|---|---|
| 1 caller | **40** | 133 |
| 16 tasks, 16 slots | **71** | 758 |
| 16 tasks, 4 slots | **383** | 846 |

The single-flight table above uses distinct keys so nothing coalesces and every call runs, measuring pure machinery overhead. `compare/benches/tower_resilience.rs` also includes hot-key tables (`-- "hot key"`) where 16 tasks share 1 or 2 keys and coalesce.

A whole tower-resilience stack vs the same stack with gateline's layer where the bulkhead was. The last row puts `Share` in place of both the bulkhead and the coalescing. 16 tasks, 16 slots:

| Stack | tower-resilience | gateline |
|---|---|---|
| Bulkhead | 212 | **34** |
| and a circuit breaker | 618 | **344** |
| and a time limiter | 976 | **643** |
| and a rate limiter | 1,255 | **856** |
| and coalescing | 1,587 | **975** |

With 1 caller, the same five stacks add 90 to 519 ns vs 5.5 to 300. With 16 tasks on 4 slots most calls wait: the bulkhead alone adds 720 ns vs 324, the stacks with a circuit breaker are tied (790 vs 786), and with coalescing `gateline` is ahead again (1,676 vs 1,324).

### DataLoader

`Pool::batch` vs the `dataloader` crate: single lookups batched into one query. Lookups per query in parentheses.

| | gateline `Pool::batch` | `dataloader::Loader` |
|---|---|---|
| 1 task | **507** (1.0) | 3,482 (1.0) |
| 16 tasks, default | **253** (8.0) | 1,008 (15.2) |
| 64 tasks, default | **289** (28.9) | 1,066 (54.2) |
| 16 tasks, full batches | **387** (16.0) | 1,064 (13.9) |
| 64 tasks, full batches | **359** (64.0) | 1,080 (44.5) |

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

Run one with `cargo run --example <name> --features tokio,tower` (add `,metrics` to print pool counters in `overload` and `database`).

## Docs

- [ARCHITECTURE.md](ARCHITECTURE.md): how it is built and tested.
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

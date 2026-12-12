# Architecture

For contributors, and for anyone who wants to know where the cost goes. See [README.md](README.md) for what `gateline` does and how to use it.

## Overview

A `Pool` is the handle callers hold and clone freely. One `Scheduler` runs on its own thread or task.

A caller that finds a free slot takes it on the fast path, without the scheduler ever seeing it. Everything else goes through the scheduler: work that has to wait, work that shares a run with other callers, and exclusive work. The scheduler is the only place ordering is decided, so there is one order.

Pool state is a few atomic words:

- **Status word:** slots in use, the total weight holding them, the floor (the lowest priority being admitted), and whether an exclusive job is active.
- **Slot bitmap:** which slot numbers are taken. Permits are numbered, so slot 3 can mean connection 3.
- **Request table:** one record per request that waits or runs through the scheduler. Its size is fixed when the pool is built.

An uncontended `acquire` (or `try_acquire`) is one atomic add on the status word and one atomic OR on the bitmap. Release is the reverse. Both are inlined into the caller and touch nothing else. Under contention, once the scheduler marks the pool tight, callers read the status word before attempting the add to avoid bouncing the cache line with an undo.

Everything a caller holds (a permit, a ticket, a group leader) is a pointer plus one word, so it is passed in two registers and never written to memory field by field. Tests pin those sizes: adding a field to any of them costs every caller a few nanoseconds.

## Invariants

- **Lock-free core.** Neither the pool nor the scheduler takes a lock. `driver::tokio::spawn_combining` (used by `Builder::spawn_tokio`) puts the scheduler behind a mutex so callers and releasers can `try_lock` and tick inline when the scheduler is parked, falling back to the Tokio task when busy or to arm an earlier timer. `driver::tokio::spawn` and `driver::spawn` take no locks at all.
- **Zero allocations after build.** Every table is sized by `Pool::new`. Tests count allocations and expect zero. A `DynamicPool` boxes a value only if it is larger than three words or aligned more strictly than a word.
- **Runtime-agnostic core.** The core never sleeps, spawns, or reads a clock it was not handed. `Scheduler::tick` does one bounded round of work and returns when it next needs to run. A driver is the loop around it: `driver::spawn` on a thread, `driver::tokio::spawn` or `driver::tokio::spawn_combining` on a task. Tests call `tick` directly with a frozen clock.
- **Zero dependencies** unless a feature is enabled.
- **Responses are read in place.** Callers that share a run all read the same response, so it does not need to be `Clone`.

## Request lifecycle

- **Permit, uncontended (`acquire`, `try_acquire`):** taken by the caller on the fast path, as above. `try_acquire` returns `Err(TryAcquireError::Busy | Rejected)` immediately without claiming a request record.
- **Permit, contended:** a single waiter registers itself in one atomic word, and whoever releases a slot next hands it over directly, as long as nothing has been queued since. With more than one waiter, the caller queues in its priority ring (skipping scheduler notifications while slots are full and its rank is already marked), and the scheduler grants slots by priority, then FIFO. A slot released while the scheduler is mid-tick is never granted past more urgent work the scheduler already holds.
- **Shared work (`share`, `enter`):** the first caller for a key runs the work. Callers that ask for the same key while it runs join it and read its response. This mostly goes through one atomic word per key and skips the scheduler.
- **Batched work (`batch`, or `submit` with a batching profile):** callers with the same key and different payloads are grouped. While a batch lingers with room left, arriving members join via the key's atomic word without waking the scheduler until the batch fills or the linger expires. One member, or a runner, runs the work once and responds to each.
- **Runner work (`submit`):** the scheduler forms groups and passes each to a dispatch closure, which the driver calls.
- **Exclusive job:** the scheduler stops admitting, drains what is running, runs the job alone, then reopens. The policy can let short critical work (a health check) bypass the drain.
- **Shedding:** raising the floor holds lower priorities in the queue. In shedding mode the pool rejects them up front instead, without queueing.
- **Headroom:** lower priorities can use only part of the request table, so high-priority work always has room to queue.

## Testing

- **loom** runs 64 models of how the atomic words can interleave.
- **Miri** runs the unit tests to cover the `unsafe` code: the payload and response cells (`src/handoff.rs`), the waker slots (`src/waker.rs`), and the type-erased values a `DynamicPool` carries (`src/erased.rs`). Every `unsafe` block documents what it relies on.
- **Tests** drive the scheduler tick by tick, and run the drivers on real threads and a real runtime.
- [`benches/study/README.md`](benches/study/README.md) lists what is not covered yet.

## Layout

| File | Contents |
|---|---|
| `src/pool.rs` | `Pool`, `DynamicPool`, state shared by callers and the scheduler |
| `src/status.rs`, `src/slab.rs` | status word and bitmaps |
| `src/acquire.rs` | permits, and the direct handoff to a single waiter |
| `src/enter.rs`, `src/flights.rs` | shared and batched work, and the per-key word |
| `src/scheduler.rs` | the scheduler |
| `src/driver.rs`, `src/driver/` | the loops that run it |
| `src/tower.rs`, `src/tower/` | tower layers |
| `src/handoff.rs`, `src/waker.rs`, `src/erased.rs` | the `unsafe` code |
| `src/metrics.rs` | counters for the `metrics` feature |
| `compare/` | benchmarks against other crates |

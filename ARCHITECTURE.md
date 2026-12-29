# Architecture

For contributors, and for anyone who wants to know where the cost goes. See [README.md](README.md) for what `gateline` does and how to use it.

## Overview

A `Pool` is the handle callers hold and clone freely. One `Scheduler` runs on its own thread or task.

A caller that finds a free slot takes it on the fast path, without the scheduler ever seeing it. Everything else goes through the scheduler: work that has to wait, work that shares a run with other callers, and exclusive work. The scheduler is the only place ordering is decided, so there is one order.

Pool state is a few atomic words:

- **Status word:** slots in use, the total weight holding them, the floor (the lowest priority being admitted), and whether an exclusive job is active.
- **Slot bitmap:** which slot numbers are taken. Permits are numbered, so slot 3 can mean connection 3.
- **Request table:** one record per request that waits or runs through the scheduler. Its size is fixed when the pool is built.

An uncontended acquire is one atomic add on the status word and one atomic OR on the bitmap. Release is the reverse. Both are inlined into the caller and touch nothing else.

Everything a caller holds (a permit, a ticket, a group leader) is a pointer plus one word, so it is passed in two registers and never written to memory field by field. Tests pin those sizes: adding a field to any of them costs every caller a few nanoseconds.

## Invariants

- **Lock-free.** Neither the pool nor the scheduler takes a lock while the pool is open. The one exception is the optional `driver::tokio::spawn_combining` driver, which puts the scheduler behind a mutex so callers can run it themselves. A closed pool keeps what is left of its scheduler behind a mutex too, which only a caller that notifies a closed pool takes.
- **Zero allocations after build.** Every table is sized by `Pool::new`. Tests count allocations and expect zero. A `DynamicPool` boxes a value only if it is larger than three words or aligned more strictly than a word. Closing the pool boxes the scheduler's state, once.
- **Runtime-agnostic core.** The core never sleeps, spawns, or reads a clock it was not handed. `Scheduler::tick` does one bounded round of work and returns when it next needs to run. A driver is the loop around it: `driver::spawn` on a thread, `driver::tokio::spawn` on a task. Tests call `tick` directly with a frozen clock.
- **Zero dependencies** unless a feature is enabled.
- **Responses are read in place.** Callers that share a run all read the same response, so it does not need to be `Clone`.

## Request lifecycle

- **Permit, uncontended:** taken by the caller, as above.
- **Permit, contended:** a single waiter registers itself in one atomic word, and whoever releases a slot next hands it over directly, as long as nothing has been queued since. With more than one waiter, the caller queues with the scheduler, which grants slots by priority, then FIFO. A queued `acquire` marks its priority as waiting in the status word as soon as it queues, so a later caller at that priority or below does not take a slot past it. A slot released while the scheduler is mid-pass is never granted past more urgent work, whether the scheduler already holds it or it is a queued `acquire` the scheduler has not seen yet. When an `acquire` queues behind exactly one waiter the scheduler holds, the tick grants that waiter first and registers the newcomer as the single waiter, so two callers on one slot return to direct handoff.
- **Shared work (`share`, `enter`):** the first caller for a key runs the work. Callers that ask for the same key while it runs join it and read its response. This mostly goes through one atomic word per key and skips the scheduler.
- **Batched work (`batch`, or `submit` with a batching profile):** callers with the same key and different payloads are grouped. One of them, or a runner, does the work once and responds to each.
- **Runner work (`submit`):** the scheduler forms groups and passes each to a dispatch closure, which the driver calls.
- **Exclusive job:** the scheduler stops admitting, drains what is running, runs the job alone, then reopens. The policy can let short critical work (a health check) bypass the drain.
- **Shedding:** raising the floor holds lower priorities in the queue. In shedding mode the pool rejects them up front instead, without queueing.
- **Closing:** dropping the `Scheduler` closes the pool for good. A driver drops it when it is stopped, when its runtime shuts down, or when its dispatch panics. Everything that waits is told `Closed`, and so is everything that asks afterwards, even if a slot is free. Work that already holds a slot finishes normally: the scheduler's state stays with the pool, and whoever notifies the closed pool (a runner completing, a permit coming back, a late request) runs one closed tick over it, which retires what has ended and rejects what has arrived. A closed pool costs an open one nothing on the fast path: the closed flag shares the byte that shedding already reads, and only paths that are about to wait look at it.
- **Headroom:** lower priorities can use only part of the request table, so high-priority work always has room to queue.

## Testing

- **loom** runs 81 models of how the atomic words can interleave.
- **Miri** runs the unit tests to cover the `unsafe` code: the payload and response cells (`src/handoff.rs`), the waker slots (`src/waker.rs`), and the type-erased values a `DynamicPool` carries (`src/erased.rs`). Every `unsafe` block documents what it relies on.
- **Tests** drive the scheduler tick by tick, and run the drivers on real threads and a real runtime.
- [`benches/study/README.md`](benches/study/README.md) lists what is not covered yet.

## Layout

| File | Contents |
|---|---|
| `src/pool.rs`, `src/pool/` | `Pool`, `DynamicPool`, state shared by callers and the scheduler |
| `src/status.rs`, `src/slab.rs` | status word and bitmaps |
| `src/acquire.rs`, `src/acquire/` | permits, and the direct handoff to a single waiter |
| `src/enter.rs`, `src/enter/`, `src/flights.rs` | shared and batched work, and the per-key word |
| `src/scheduler.rs`, `src/scheduler/` | the scheduler |
| `src/driver.rs`, `src/driver/` | the loops that run it |
| `src/tower.rs`, `src/tower/` | tower layers |
| `src/handoff.rs`, `src/waker.rs`, `src/erased.rs` | the `unsafe` code |
| `src/metrics.rs` | counters for the `metrics` feature |
| `compare/` | benchmarks against other crates |

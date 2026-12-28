# Changelog

What changed in each published version of `gateline`. Versions follow [semantic versioning](https://semver.org); before 1.0, a new minor version may break the API.

## Unreleased

### Performance

- **Shared work under a coalesce window that never closes reads no clock.** With every priority's `coalesce_window` at `Duration::MAX`, a caller that starts shared work has no moment to record and one that joins it none to compare, so neither reads the clock. In `benches/primitives.rs` a keyed `enter` that nobody else shares costs 21 ns under such a policy, and 39 under the default window of a millisecond, as before. A policy that closes the window later is not joined late: work that started with no moment recorded counts as having started when the pool did.
- **An acquire the pool sheds is told so sooner.** A take refused by a full pool asks where the floor is of the pool status it has just read, where it made a call and read it again: about 0.4 ns of 6.
- **An owned acquire that finds room is the fast path in its caller again.** `acquire_owned` and its `poll` were a call each, with the acquire and then the permit handed between them through memory. In `benches/primitives.rs` an owned acquire and give-back with room cost 12 ns in 0.2.0, where 0.1.0's cost 6.2; they cost 6.3. The tower limit rows of the comparison gain 2 to 3%.
- **A give-back beside nobody that waits is compiled into its caller again.** The handoffs to a sole waiter and along the line are out of line. An acquire and give-back with room cost 4.5 ns in the same bench, from 4.7.

## 0.2.1

### Deprecated

- **`Builder::build` and `DynamicBuilder::build`**, for `unstarted`, which is the same finisher under a name that says what it leaves undone. `build` reads as the usual way to finish a builder, and it is the one way that starts nothing: a pool whose scheduler is dropped is closed, `let (pool, _) = ...` included, and one whose scheduler nobody ticks never serves a caller that has to wait. A pool that runs by itself finishes with `spawn` or `spawn_tokio`.

### Added

- **`Builder::unstarted` and `DynamicBuilder::unstarted`**: the pool and its scheduler with nothing driving it, for a `driver` function or for ticks by hand.
- **`#[must_use]` on `Scheduler`, `driver::Handle`, and `driver::tokio::Handle`**, so one that is discarded as a statement is a warning. A `let _ =` or a `_` in a pattern is not caught.
- **The `recipes` and `performance` pages** of the docs: a short program for each thing a pool is reached for, run as doctests, and what a profile or a dashboard shows with what to change. The front page says when to reach for a pool and when not.

### Changed

- **`Closed` says why**: "the pool is closed: its scheduler was stopped or dropped".

## 0.2.0

### Breaking

- **A pool whose scheduler has gone is closed.** Dropping the `Scheduler` closes the pool for good: a driver's `stop`, a runtime that shuts down under the scheduler's task, and a dispatch closure that panics all come to that. Whoever is waiting is told so at once, and so is whoever asks afterwards, whether or not a slot is free. Work that already holds a slot finishes as usual. In 0.1.0 those callers waited forever.
- **`Closed` is a new variant** of `Error`, `Outcome`, `Entered`, `WorkError`, and `tower::Error`. A `match` on any of them needs an arm for it.
- **`Error`, `TryAcquireError`, `WorkError`, and `tower::Error` are `#[non_exhaustive]`.** A `match` on one needs a wildcard arm, and a reason added later is not a breaking change.
- **`PoolStatus::with_queued` is no longer public.**

### Added

- **`try_acquire`, `try_acquire_weighted`, `try_acquire_owned`, and `try_acquire_owned_weighted`** on `Pool` and `DynamicPool`: a slot if one is free right now, and `TryAcquireError` if not. They never wait, never reach the scheduler, and claim no request record.

### Performance

- **A contended `acquire` no longer costs a scheduler tick for each handoff.** With several acquires waiting, whoever gives a slot back hands it to the next in line, and the scheduler ticks once for a thousand or so. With 16 tasks on 4 permits, an acquire and release cost 142 ns over the bare loop, where 0.1.0's cost 281. The README has the tables.
- **Not everything is faster.** An uncontended acquire and release cost 4.5 ns, where 0.1.0's cost 3.7, and with barely more tasks than slots a contended one is slower than it was. Both are in the [TODO list](benches/study/README.md).

### Fixed

- **A queued `acquire` holds its place from the moment it queues.** It marks its priority as waiting when it queues, where 0.1.0 waited for the scheduler's next tick. Until that tick a caller on the fast path could take a free slot past it.
- **A batch that lost its key to a newer group could end the scheduler in a debug build**, when the newer group was then rejected in the same pass. Every caller was left waiting.

What a profile or a dashboard shows, why, and what to change.

The first half is for a service that has no pool yet, the second for one that has.

The numbers are from the README's benchmark tables, in nanoseconds for each operation,
measured in an 8-core Linux VM on one Arm laptop. Compare the ratios; the tables and the
benchmarks behind them are in the repository's `compare` crate.

# In a service that has no pool yet

## Time in `tokio::sync::batch_semaphore`, or in a mutex under it

On a path that takes a permit for each request. tokio's semaphore keeps its waiters in a
list under a mutex, and takes that mutex every time a permit goes back, whether anyone waits
or not. A pool gives a free slot out and takes it back with one atomic instruction each, and
hands a slot from whoever gives it back to the next in line without a lock.

Change `Semaphore::acquire` for [`Pool::acquire`](crate::Pool::acquire):
[a limit](crate::recipes#a-limit). Sixteen tasks on sixteen permits add 14 ns to the same
loop with no semaphore, against 145. On four permits, where most acquires wait, 142 against
475.

## A `ConcurrencyLimitLayer` that costs more than the handler under it

tower's limit is the same semaphore, with an owned permit for each request.

Change it for [`AdmitLayer`](crate::tower::AdmitLayer):
[priorities in a tower stack](crate::recipes#priorities-in-a-tower-stack). Sixteen tasks on
sixteen slots add 34 ns to each call, against 168; on four slots 151 against 516.

## Health checks or user requests slow down when background work arrives

Their p99 climbs with the background load, and the limit is full. A semaphore serves in the
order callers arrived, so a health check waits behind every report that came before it, and
an orchestrator that times the health check out restarts a healthy instance.

Give each kind of work its priority, and under overload turn the least urgent away with
[`shed_below`](crate::Pool::shed_below):
[priorities in a tower stack](crate::recipes#priorities-in-a-tower-stack). In
`examples/overload.rs`, four slots flooded with reports, the health check's p99 is 46 ms in
arrival order and 7 ms by priority, and a page's p99 goes from 47 ms to 11, and to 7 with
shedding.

## The same query runs many times at once

After a cache entry expires, or a cold start: every caller that misses runs it. With
[`share`](crate::Pool::share) the first caller for a key runs it and whoever asks meanwhile
reads that one result, inside the same limit as everything else:
[single-flight](crate::recipes#single-flight). In `examples/single_flight.rs`, 300 callers
and 3 missing pages make 3 fetches. As a tower layer, the sharing adds 73 ns to a call:
sixteen tasks on sixteen slots.

Whoever asks up to a millisecond after the work began shares it, by default. If the result
is as good whenever in the run it is asked for, set
[`coalesce_window`](crate::Builder::coalesce_window) to `Duration::MAX`: callers share for
as long as the work runs, and the caller that starts it reads no clock, which is about half
of what the call costs when nobody else asks.

## One query for each row

A request that looks up many rows one at a time, each lookup a round trip of its own. With
[`batch`](crate::Pool::batch) the lookups that wait together go to one call:
[batching](crate::recipes#batching). A lookup costs 258 ns at sixteen tasks, against 1,017
for the `dataloader` crate, whose batches are larger by default: see
[small batches](#batches-are-smaller-than-expected).

## Health checks fail during a migration

Or a rebuild, a snapshot, anything that takes a lock to stop the world: the lock stops the
health checks too. An exclusive job drains the pool and runs alone, and critical work still
gets past it: [an exclusive job](crate::recipes#an-exclusive-job).

## A few heavy requests exhaust what the limit was there to protect

Memory, or the database's own capacity, while the limit still has slots free. A slot counts
requests, not their cost. Give the heavy ones a weight, and a priority a weight limit:
[weights](crate::recipes#weights).

# In a service that has a pool

[`Pool::status`](crate::Pool::status) says what the pool is doing now: slots busy, the
floor, a drain. With the `metrics` feature, `Pool::metrics` counts what waited, what was
rejected and what was told the pool was full.

## Every call is told `Closed`

The scheduler has gone: it was stopped, or dropped. A pool from
[`unstarted`](crate::Builder::unstarted) closes when the scheduler it returned is dropped,
`let (pool, _) = ...` included. Finish the builder with [`spawn`](crate::Builder::spawn) or
[`spawn_tokio`](crate::Builder::spawn_tokio), and keep the handle only to stop the pool. On
tokio the scheduler also goes when its runtime shuts down.

## A caller waits and is never served

One of these:

- The scheduler came from [`unstarted`](crate::Builder::unstarted) and nobody ticks it. A
  caller that finds a slot free takes it, so the pool works until the first one has to wait.
- A floor was raised with [`raise_floor`](crate::Pool::raise_floor) and never lowered: work
  below it waits. [`status`](crate::Pool::status) shows the floor.
- An exclusive job holds the pool, or waits for a permit that is never dropped.

## Callers are told `Full` while few of them wait

The pool has room for a fixed number of requests, thirty-two for each slot by default, and a
request keeps its place until its response is dropped. A waiter that gave up, on a timeout
say, keeps its place until a slot comes back, so under long holds and short timeouts the
places fill with callers that have left. Raise
[`max_requests`](crate::Builder::max_requests), or hold slots for less time.

## The scheduler's thread keeps a core busy

The thread from [`spawn`](crate::Builder::spawn) spins for up to 50 microseconds before it
sleeps, so that a pool in steady use is served without a wake.
[`spin_up_to`](crate::driver::Handle::spin_up_to) lowers that, to nothing if the core is
needed elsewhere. On tokio the scheduler is a task and does not spin.

## `__aarch64_cas` or `__aarch64_ldadd` in a profile, on Arm Linux

Every atomic instruction is a function call there unless the build says the processor has
them: `-C target-feature=+lse`. This repository's `.cargo/config.toml` sets it, and a crate
that depends on this one does not inherit that file. Without it an uncontended acquire and
release is 4.8 ns, with it 4.5.

## A batch linger or a starvation timeout under a millisecond comes late

On tokio. Its timer ticks once a millisecond, and a deadline lands on the tick after it. See
[`driver`](crate::driver).

## Batches are smaller than expected

A batch runs as soon as a slot is free for it, with whatever has joined by then.
[`batch_linger`](crate::Builder::batch_linger) makes it wait for more, up to the batch's
size limit. If the query is the expensive part, the size of a batch matters more than the
time a lookup spends in the pool.

## Two tasks on one slot are no faster than on a semaphore

They are not: 168 ns against 185. Each acquire there waits for the other task to wake and
give the slot back, and the wake costs the same whoever asks for it.

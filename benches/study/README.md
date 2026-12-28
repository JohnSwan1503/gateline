# TODO

Known gaps in `gateline`, most pressing first. The cost study this list came from (measurements, what was tried, what was ruled out) is in this file's git history.

## Correctness, API, and docs

1. **Work other than `acquire` is ordered only once the scheduler has seen it.** A queued `acquire` marks its rank as waiting when it queues, so nothing at its priority or below takes a slot past it. Work that comes in through `submit` or `enter` does not: it sits in a per-priority queue until the scheduler's next tick attaches it. Until then a caller on the fast path can take a free slot past it, and a slot released while a tick is mid-pass goes to the most urgent work that tick attached. Neither direct handoff passes it: the one to a single waiter is skipped once anything has queued, and the one along the line once a more urgent rank is marked, which critical work does as it is pushed while a line stands. Not tried: the same mark for an `enter` that found no room, which is one atomic OR. Not measured: the mark for `submit`, which needs a read of the status word on every submission into a full pool. Two narrower gaps remain for `acquire` itself. One that queues in the instant the scheduler clears its rank's mark waits unmarked until the next tick. And one that gives up before any tick leaves its rank marked until the next tick, which sends later acquires at that rank or below through the scheduler meanwhile.
2. **A dispatch closure that owns a pool handle leaks the pool under `driver::tokio::spawn_combining`.** It is a reference cycle: the pool holds the dispatch and the dispatch holds the pool. A pool built with `Builder::spawn_tokio_combining_with` avoids it, because its dispatch borrows the pool per call. Five tests of the hand-wired form still run under Miri with leak checking off.
3. **`Dispatch::group` is zero for work dispatched by its own caller.** A dispatch closure that keys anything by group number sees zero for those.
4. **A waiter that gives up keeps its request record until a slot comes back.** The scheduler stops at the first waiting group it cannot send, so cancelled ones behind it are not rejected until the pool has room. With every slot held for a long time, callers that time out and retry fill the request table, and `acquire` then returns `Error::Full` although nothing live is waiting. With `max_requests(64)` and one slot, 59 timed-out waiters are enough. Not tried: the caller putting its request on the finished-work list as it gives up, so the next tick frees it.
5. **A group whose `Dispatch` is lost is never completed, and closing the pool does not reach it.** A `Job` completes its group when it is dropped, and a closing pool rejects whatever the scheduler still holds. A `Dispatch` dropped before it became a `Job`, in a channel that shut down or in a dispatch closure that panicked, is neither: the group is no longer the scheduler's, and its members wait.
6. **A dispatch closure that panics on a caller's thread takes the slot with it.** Under `driver::tokio::spawn_combining` a submission that finds a slot free is dispatched by its own caller. The scheduler is still there, so the pool is not closed, and the group's slot is not given back.
7. **A closed pool cannot be asked whether it is closed.** A caller learns it from `Error::Closed`. Not added: `Pool::is_closed`.
8. **A pool cannot run without a driver.** Every pool needs a thread or a task for its scheduler, so it is no drop-in for a semaphore where neither may be started, and its caller has a handle to keep or to drop on purpose. Under `driver::tokio::spawn_combining` a caller whose notification finds the scheduler asleep already ticks in its place. What the task still does there is what a driverless mode would have to do without: it holds the one timer, for the starvation timeout, the coalesce window and the batch linger; it takes over when a caller's four ticks are spent, or when a notifier finds the lock held; it ticks for whoever gives a slot back, who has work of their own to get on with; and it closes the pool as it ends. So: a release that ticks, a rule for a notification that finds the lock held with no task to wake, timed policy refused or checked only when a caller happens to tick, a clock for the direct paths with no driver to hand one over, a `close` to call, and loom models of the new handoff. Not designed.

## Testing

9. **Scheduler handling of shared keys is not model-checked.** The loom models cover the atomic words callers touch. What the scheduler does with a key that callers are sharing is covered only by tests: step by step, and a multi-caller stress test on four threads.
10. **Not all older loom models have been mutation-tested.** A passing model only proves as much as the bugs it has been shown to catch. The six newest models catch seven planted bugs. The older ones have not all been through that.
11. **One shipped instruction is not the one that is modelled.** Pushing onto the finished-work list reads the list head with a plain load. Under loom it uses a no-op atomic OR instead, because loom explored 36 executions with the load vs 328,739 without. The compare-and-swap that follows checks whichever value was read.

## Performance

12. **An uncontended acquire and release cost 4.5 ns, where 0.1.0's cost 3.8** (`primitives`, one thread, with 0.1.0 measured beside it). The line added two looks to a take, at whether a line stands and at whether the pool was just full, and one to a give-back, at whether a line stands. They are what is left: with all three taken out the row reads 3.9. The take's look at the line costs about 0.2 ns and the give-back's about 0.2; the look at whether the pool was just full does not show. It was 4.7 until the give-back's handoffs went out of line, which had made every give-back a call. Tried and not adopted: a relaxed load for the look at the line, which gave 0.1 ns here and cost an owned acquire 0.4; and the policy's default `accepts` compiled in where it is called through a pointer, which changed nothing. Not tried: one hint for a take to read in place of its two looks, and a give-back that learns of the line from a word it reads already.
13. **With barely more tasks than slots, a contended acquire is slower than 0.1.0's.** 5 tasks on 4 slots with two worker threads: 260 to 285 ns for an acquire and release, where 0.1.0 took about 220. Both are ahead of tokio's semaphore at about 350. With 16 tasks on 4 slots the same change about halved the cost.
14. **A caller that leads a single-flight reads the clock.** One `Instant::now()` to timestamp the start, so the next caller for that key can tell whether it is still inside the coalesce window. That is 13.7 ns of the 39 ns an uncontended keyed `enter` costs. Not tried: a cheaper clock supplied by the driver, and skipping the timestamp under a policy whose window never closes.
15. **On one worker, a contended acquire is only about 5% ahead of tokio's.** Slots go along the line and then the rank's open ring with no tick (see `src/acquire.rs`), at about 22 locked instructions per acquire and release against tokio's 25, but at more plain ones. What is left is a request record to claim and release and a ring position each way.
16. **Mixed work still ticks.** The open ring serves acquires of one weight. A submission, another weight, or an exclusive job at the front stops the slot there and wakes the scheduler. Not tried: going past the first of several weights that fit.
17. **`submit` to a runner was slower than a hand-rolled channel + oneshot in three workloads** when last measured, by the bench in this file's history: two tasks on one slot, one slot per task under the task driver, and batches of one.
18. **A failed fast-path attempt is not free.** With 16 tasks on 4 slots, `enter` pays 3 to 9% for the attempt with a key and 1 to 4% without. Not tried: a flag that says something is already waiting, and backoff after a failure.
19. **A caller that arrives too late to share a run starts a scheduler-run group for its key**, and the key stays with the scheduler until that group is done.
20. **A batch that has lost its key to a newer group still waits out its linger.** A request for the key that cannot join the batch starts a group of its own, and from then on the scheduler joins new requests to that one. The older batch can no longer grow, but it is held until its linger is up.
21. **`Priority::index` is a popcount**, which on ARM goes through the vector registers. A trailing-zero count measured 1.4 to 2.6 ns better on three scheduler rows and mixed on the rest. Not adopted.
22. **A request record is claimed by scanning from the thread's home index.** Claiming the home index without checking, the way a slot is claimed, saved 0.7 to 1.9 ns for a caller that leads alone and cost 0.9 to 1.5 ns for a thread holding many requests at once, which finds its home taken every time. Not tried: trying the home only when the thread has reason to think it is free.
23. **The tower layers clone the pool handle on every call**, the same way tower's `ConcurrencyLimit` clones its semaphore: two writes to a cache line every caller shares. For 1 caller `Admit` adds 5.7 ns per call, of which the permit is 4.5.
24. **Under the thread driver a single waiter rarely gets the direct handoff.** That handoff needs the scheduler asleep, and `driver::spawn`'s thread spins between ticks. The tokio drivers do not spin. The line and the open ring do not ask it.
25. **A single waiter asking for a different weight than the holders costs a release and a take.** Whoever gives a slot back takes one afresh for it, at its own weight. While that weight does not fit yet, every release still wakes the scheduler to look.
26. **Keyless work and runner work never take the single-waiter handoff.** Only `acquire` and the first caller for a key do.
27. **With one or two tasks, tokio runtime state matters more than the pool.** Some runs read 35 to 70 ns/op higher on every row. The cause is unknown.

## Housekeeping

28. **The probe build (`--cfg gateline_probe`) has nothing that prints its counters** since the bench that did was replaced. Wire it into `compare/` or delete `src/probe.rs`.
29. **A driver written outside the crate cannot use the direct paths.** They depend on `Pool::hand_clock`, which is crate-private.
30. **Comments on the direct paths are working notes**: accurate, but not yet reviewed as a whole.

## Measuring a change

`benches/primitives.rs` times each operation in isolation. `ab.py` runs it for two trees, alternating, and prints the medians side by side:

```sh
mkdir -p target/base && git archive HEAD | tar -x -C target/base
benches/study/ab.py --runs 7 base=target/base new=. -- "acquire with room"
```

A difference of 1 to 2 ns is often code layout, not cost. The header of `ab.py` explains how to tell. The cross-crate benches are in [`compare/`](../../compare); see [`benches/README.md`](../README.md).

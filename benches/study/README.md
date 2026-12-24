# TODO

Known gaps in `gateline`, most pressing first. The cost study this list came from (measurements, what was tried, what was ruled out) is in this file's git history.

## Correctness, API, and docs

1. **Work other than `acquire` is ordered only once the scheduler has seen it.** A queued `acquire` marks its rank as waiting when it queues, so nothing at its priority or below takes a slot past it. Work that comes in through `submit` or `enter` does not: it sits in a per-priority queue until the scheduler's next tick attaches it. Until then a caller on the fast path can take a free slot past it, and a slot released while a tick is mid-pass goes to the most urgent work that tick attached. Neither direct handoff passes it: the one to a single waiter is skipped once anything has queued, and the one along the line once a more urgent rank is marked, which critical work does as it is pushed while a line stands. Not tried: the same mark for an `enter` that found no room, which is one atomic OR. Not measured: the mark for `submit`, which needs a read of the status word on every submission into a full pool. Two narrower gaps remain for `acquire` itself. One that queues in the instant the scheduler clears its rank's mark waits unmarked until the next tick. And one that gives up before any tick leaves its rank marked until the next tick, which sends later acquires at that rank or below through the scheduler meanwhile.
2. **The crate's front page on docs.rs is not the README's opening.** `src/lib.rs` still opens with the older description, "A pool of slots and the scheduler that hands them out".
3. **The benchmark numbers are measured with `+lse`, and nothing says so.** The flag is in this repo's `.cargo/config.toml`, which does not ship with the crate. On Arm Linux a crate that depends on `gateline` gets outline atomics, a function call for each atomic operation, unless it sets `-C target-feature=+lse` itself. Not measured: how far each README row moves without the flag.
4. **A dispatch closure that owns a pool handle leaks the pool under `driver::tokio::spawn_combining`.** It is a reference cycle: the pool holds the dispatch and the dispatch holds the pool. A pool built with `Builder::spawn_tokio_combining_with` avoids it, because its dispatch borrows the pool per call. Five tests of the hand-wired form still run under Miri with leak checking off.
5. **`Dispatch::group` is zero for work dispatched by its own caller.** A dispatch closure that keys anything by group number sees zero for those.
6. **A waiter that gives up keeps its request record until a slot comes back.** The scheduler stops at the first waiting group it cannot send, so cancelled ones behind it are not rejected until the pool has room. With every slot held for a long time, callers that time out and retry fill the request table, and `acquire` then returns `Error::Full` although nothing live is waiting. With `max_requests(64)` and one slot, 59 timed-out waiters are enough. Not tried: the caller putting its request on the finished-work list as it gives up, so the next tick frees it.

## Testing

7. **Scheduler handling of shared keys is not model-checked.** The loom models cover the atomic words callers touch. What the scheduler does with a key that callers are sharing is covered only by tests: step by step, and a multi-caller stress test on four threads.
8. **Not all older loom models have been mutation-tested.** A passing model only proves as much as the bugs it has been shown to catch. The six newest models catch seven planted bugs. The older ones have not all been through that.
9. **One shipped instruction is not the one that is modelled.** Pushing onto the finished-work list reads the list head with a plain load. Under loom it uses a no-op atomic OR instead, because loom explored 36 executions with the load vs 328,739 without. The compare-and-swap that follows checks whichever value was read.

## Performance

10. **A caller that leads a single-flight reads the clock.** One `Instant::now()` to timestamp the start, so the next caller for that key can tell whether it is still inside the coalesce window. That is 13.7 ns of the 39 ns an uncontended keyed `enter` costs. Not tried: a cheaper clock supplied by the driver, and skipping the timestamp under a policy whose window never closes.
11. **On one worker, a contended acquire is only about 5% ahead of tokio's.** Slots go along the line and then the rank's open ring with no tick (see `src/acquire.rs`), at about 22 locked instructions per acquire and release against tokio's 25, but at more plain ones. What is left is a request record to claim and release and a ring position each way.
12. **Mixed work still ticks.** The open ring serves acquires of one weight. A submission, another weight, or an exclusive job at the front stops the slot there and wakes the scheduler. Not tried: going past the first of several weights that fit.
13. **`submit` to a runner was slower than a hand-rolled channel + oneshot in three workloads** when last measured, by the bench in this file's history: two tasks on one slot, one slot per task under the task driver, and batches of one.
14. **A failed fast-path attempt is not free.** With 16 tasks on 4 slots, `enter` pays 3 to 9% for the attempt with a key and 1 to 4% without. Not tried: a flag that says something is already waiting, and backoff after a failure.
15. **A caller that arrives too late to share a run starts a scheduler-run group for its key**, and the key stays with the scheduler until that group is done.
16. **A batch that has lost its key to a newer group still waits out its linger.** A request for the key that cannot join the batch starts a group of its own, and from then on the scheduler joins new requests to that one. The older batch can no longer grow, but it is held until its linger is up.
17. **`Priority::index` is a popcount**, which on ARM goes through the vector registers. A trailing-zero count measured 1.4 to 2.6 ns better on three scheduler rows and mixed on the rest. Not adopted.
18. **A request record is claimed by scanning from the thread's home index.** Claiming the home index without checking, the way a slot is claimed, saved 0.7 to 1.9 ns for a caller that leads alone and cost 0.9 to 1.5 ns for a thread holding many requests at once, which finds its home taken every time. Not tried: trying the home only when the thread has reason to think it is free.
19. **The tower layers clone the pool handle on every call**, the same way tower's `ConcurrencyLimit` clones its semaphore: two writes to a cache line every caller shares. For 1 caller `Admit` adds 5.4 ns per call, of which the permit is 3.8.
20. **Under the thread driver a single waiter rarely gets the direct handoff.** That handoff needs the scheduler asleep, and `driver::spawn`'s thread spins between ticks. The tokio drivers do not spin. The line and the open ring do not ask it.
21. **A single waiter asking for a different weight than the holders costs a release and a take.** Whoever gives a slot back takes one afresh for it, at its own weight. While that weight does not fit yet, every release still wakes the scheduler to look.
22. **Keyless work and runner work never take the single-waiter handoff.** Only `acquire` and the first caller for a key do.
23. **With one or two tasks, tokio runtime state matters more than the pool.** Some runs read 35 to 70 ns/op higher on every row. The cause is unknown.

## Housekeeping

24. **The probe build (`--cfg gateline_probe`) has nothing that prints its counters** since the bench that did was replaced. Wire it into `compare/` or delete `src/probe.rs`.
25. **A driver written outside the crate cannot use the direct paths.** They depend on `Pool::hand_clock`, which is crate-private.
26. **Comments on the direct paths are working notes**: accurate, but not yet reviewed as a whole.

## Measuring a change

`benches/primitives.rs` times each operation in isolation. `ab.py` runs it for two trees, alternating, and prints the medians side by side:

```sh
mkdir -p target/base && git archive HEAD | tar -x -C target/base
benches/study/ab.py --runs 7 base=target/base new=. -- "acquire with room"
```

A difference of 1 to 2 ns is often code layout, not cost. The header of `ab.py` explains how to tell. The cross-crate benches are in [`compare/`](../../compare); see [`benches/README.md`](../README.md).

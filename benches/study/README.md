# Left to harden

What is known to be unfinished in gateline, most pressing first. The study this list came out of, with its measurements and what was tried and ruled out, is in this file's history.

## Correctness and checking

1. **The scheduler's handling of shared keys is not model-checked.** The words callers move are modelled under loom. What the scheduler does with a key that callers are sharing is covered by tests only: step by step, and by many callers at once on four threads.
2. **The older loom models have not all been tested against deliberate bugs.** A model that passes proves only as much as the bugs it has been shown to catch. The newest six models catch seven planted bugs; the older ones have not all been put to that.
3. **One instruction that ships is not the one that is modelled.** Pushing onto the list of finished work reads the list's head with a plain load; under loom it uses an atomic OR of nothing, because loom explored 36 runs with the load and 328,739 without. The compare-and-swap that follows checks whichever value was read.
4. **A dispatch that owns a handle to its pool leaks the pool under `driver::tokio::spawn_combining`.** The pool keeps the dispatch and the dispatch keeps the pool. A pool made with `Builder::spawn_tokio_combining_with` does not have this, because its dispatch is lent the pool for each call. Five tests of the hand-wired form still run under Miri with leak checking off.
5. **`Dispatch::group` is zero for work its own caller dispatched.** A dispatch closure that keys anything by the group number sees zero for those.
6. **One test of the thread driver fails about once in 200 runs**, and more often on a busy machine: `a_closed_loop_keeps_the_driver_awake_and_a_ceiling_of_zero_parks_it`. It counts how often a request finds the driver parked, which is a race between the driver going to sleep and its caller coming back.

## Cost

7. **When more than one caller waits for a slot, each handover goes through the scheduler.** A single waiter is handed its slot directly by whoever gives one back. Two or more are queued, granted and retired by the scheduler task. This is the 16 tasks on 4 permits row in `compare/benches/semaphores.rs`, where async-lock's semaphore is ahead.
8. **Two waiting acquires keep each other with the scheduler.** Once the scheduler holds one waiting acquire, the next one queues behind it, and the direct handover of item 7 is not used again until a moment when nobody waits.
9. **A caller that leads its key's flight reads the clock.** One `Instant::now()`, to stamp when the flight left, so that whoever comes for the key next can tell whether it is still within the coalesce window. That is 13.7 ns of the 39 a keyed `enter` costs alone. Not tried: a cheaper clock handed over by the driver, and no stamp under a policy whose window never closes.
10. **The tower layers clone the pool handle for every call**, as tower's `ConcurrencyLimit` clones its semaphore: two writes to a line that every caller shares. For one caller `Admit` adds 5.4 ns to a call, of which the permit is 3.8.
11. **A request's record is claimed by a scan from the thread's home.** Claiming the home with no look, as a slot is claimed, took 0.7 to 1.9 ns off a caller that leads alone and put 0.9 to 1.5 ns on a thread that holds many requests at once, which finds its home taken every time. Not tried: trying the home only while the thread has reason to think it free.
12. **A fast path that is tried and fails still costs.** With 4 slots for 16 tasks, `enter` pays 3 to 9% for the attempt with a key and 1 to 4% without. Not tried: a flag that says something is already waiting, and backing off after a failure.
13. **Under the thread driver a lone waiter is seldom handed its slot directly.** That handover needs the scheduler asleep, and `driver::spawn`'s thread spins between ticks. The tokio drivers do not spin.
14. **A lone waiter that asks for a different weight than the holders gets a scheduler wake-up for every slot given back**, until one can serve it.
15. **A caller that arrives too late to share a run starts a scheduler-run group for its key**, and that key stays with the scheduler until the group is done.
16. **With one or two tasks, the tokio runtime's state decides more than the pool does.** Some runs read 35 to 70 ns an operation higher on every row. What puts a run there is not known.
17. **`submit` to a runner was behind a hand-built channel and oneshot in three shapes** when last measured, by the bench this list's history holds: two tasks for one slot, a slot for every task under the task driver, and batches of one.
18. **`Priority::index` is a population count**, which on ARM goes through the vector registers. A trailing-zero count measured 1.4 to 2.6 ns better on three scheduler rows and mixed on the rest; not adopted.

## Interface and housekeeping

19. **A driver written outside the crate cannot use the direct paths.** `Pool::hand_clock`, which they depend on, is crate-private.
20. **Work with no key, and work handed to a runner, never take the single-waiter handover of item 7.** Only `acquire` and the first caller for a key do.
21. **The counting build (`--cfg gateline_probe`) has nothing that prints its counts** since the bench that did was replaced. Wire it into `compare/` or remove `src/probe.rs`.
22. **Comments on the direct paths are working notes**: true, but not yet read through as a whole.

## Measuring a change

`benches/primitives.rs` times each operation alone. `ab.py` runs it for two trees alternately and prints the medians side by side:

```sh
mkdir -p target/base && git archive HEAD | tar -x -C target/base
benches/study/ab.py --runs 7 base=target/base new=. -- "acquire with room"
```

A difference of a nanosecond or two is often code layout, not cost. `ab.py`'s header says how to tell. The benches that set gateline beside other crates are in [`compare/`](../../compare); see [`benches/README.md`](../README.md).

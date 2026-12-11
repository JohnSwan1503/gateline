# How gateline is built

For whoever means to change the crate, or wants to know why it costs what it costs. [README.md](README.md) says what it does and how to use it.

## The shape

There is a `Pool`, which callers hold and clone freely, and one `Scheduler`, which runs on a thread or a task of its own.

A caller that finds a slot free takes it without the scheduler ever hearing of it. Everything else goes to the scheduler: work that has to wait, work that shares a run with other callers, and work that needs the pool to itself. The scheduler is the only thing that decides order, so there is one order.

The pool's state is a few atomic words:

- **The status word** counts the slots in use and the weight of the work holding them, and carries the floor (the lowest priority being let in) and whether an exclusive job is under way.
- **The slot bitmap** says which slot numbers are taken. A permit has a number, so that slot 3 can mean connection 3.
- **The request table** has one record for each piece of work that waits or runs through the scheduler. Its size is fixed when the pool is built.

Taking a permit when there is room is one atomic add to the status word and one atomic OR on the bitmap. Giving it back is the reverse. That path is compiled into the caller and touches nothing else.

What a caller holds (a permit, a ticket, the leader of a group) is a pointer and one word, so it is handed about in two registers and never written to memory in pieces. Tests pin those sizes: a field added to one of them costs every caller a few nanoseconds.

## Rules the code keeps

- **No locks.** Neither the pool nor the scheduler takes one. One optional driver, `driver::tokio::spawn_combining`, puts the scheduler behind a mutex so that callers can run it themselves.
- **No allocation once the pool is built.** Every table is sized by `Pool::new`. Tests count allocations and expect none. A `DynamicPool` boxes a value only if it is larger than three words, or aligned more strictly than one.
- **No runtime inside.** The core never sleeps, spawns, or reads a clock it was not handed. `Scheduler::tick` does one bounded round of work and says when it next needs calling. A driver is the loop around it: `driver::spawn` on a thread, `driver::tokio::spawn` on a task. Tests call `tick` by hand with a clock that stands still.
- **No dependencies** unless a feature asks for them.
- **Responses are read where they were written.** Callers that share a run all read the one response, so it need not be `Clone`.

## What happens to a piece of work

- **A permit, with room:** taken by the caller, as above.
- **A permit, with no room:** if nobody else waits, the caller leaves a note in one word, and whoever next gives a slot back hands it straight over. If others already wait, the caller queues for the scheduler, which grants slots by priority and then by arrival.
- **Shared work (`share`, `enter`):** the first caller for a key runs the work. Callers that ask for the same key while it runs join it and read its response. Mostly they do this through one word per key, without the scheduler.
- **Batched work (`batch`, or `submit` with a batching profile):** callers with one key and different questions are gathered. One of them, or a runner, does the work once and answers each.
- **Work for a runner (`submit`):** the scheduler forms groups and hands each to a dispatch closure, which the driver calls.
- **An exclusive job:** the scheduler stops letting work in, waits for what is running to finish, runs the job alone, and opens again. The policy may let brief critical work, such as a health check, past it.
- **Shedding:** raising the floor holds lower priorities back. Told to shed, the pool turns them away instead, at the door, without queueing them.
- **Room:** each priority may use only part of the request table, so urgent work always has somewhere to wait.

## How it is checked

- **loom** runs 64 models of the ways the atomic words can interleave.
- **Miri** runs the unit tests, for the code that uses `unsafe`: the cells that hold payloads and responses (`src/handoff.rs`), the waker slots (`src/waker.rs`), and the values a `DynamicPool` carries without their types (`src/erased.rs`). Each `unsafe` block says what it relies on.
- **Tests** drive the scheduler tick by tick, and run the drivers on real threads and a real runtime.
- [`benches/study/README.md`](benches/study/README.md) lists what is not yet covered.

## Where things are

| File | What is in it |
|---|---|
| `src/pool.rs` | `Pool`, `DynamicPool`, what callers and the scheduler share |
| `src/status.rs`, `src/slab.rs` | the status word and the bitmaps |
| `src/acquire.rs` | permits, and the direct handover to a single waiter |
| `src/enter.rs`, `src/flights.rs` | shared and batched work, and the word per key |
| `src/scheduler.rs` | the scheduler |
| `src/driver.rs`, `src/driver/` | the loops that run it |
| `src/tower.rs`, `src/tower/` | the tower layers |
| `src/handoff.rs`, `src/waker.rs`, `src/erased.rs` | the `unsafe` parts |
| `src/metrics.rs` | the counters of the `metrics` feature |
| `compare/` | benchmarks against other crates |

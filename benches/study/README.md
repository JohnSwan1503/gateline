# Can gateline cost what a tokio semaphore costs?

A study of where a request's time goes, made on 2026-11-11 against commit `1967e3d`, on the
8-core aarch64 Linux machine the top-level README's figures come from. What it measured with
is in this tree: the rows of `benches/models.rs` and `benches/words.rs`, the counters behind
`--cfg probe`, and the scripts beside this file. What it found worth having is in the
commits after `1967e3d`. This file is the findings, and the list of what is left to harden.

The question: one admission decision does the work of a semaphore, a priority queue, a
single-flight group and a batcher. Can the pool offer those at the cost of a
`tokio::sync::Semaphore`, or of the stack a user would otherwise build from one?

## The answer

For `lease` and `enter`: yes with a slot for every task, yes with one task, and with four
slots for sixteen tasks they are ahead of what they are read against. For `submit`: yes with
one task under the combining driver; with four slots for sixteen it beats one stack and
trails the other; with a slot for every task only when any thread may call the dispatch
closure, which is not public yet. With two tasks for one slot, no, for all three: every
handover goes through the scheduler, and nothing merged here changes that. (Two of those
have changed since; see [left to harden](#left-to-harden).)

Four workers, ns an operation, medians of seven alternating runs of the tree as merged
against a copy of `1967e3d`. Columns are tasks / slots.

| | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| the loop with nothing in it | 282 | 140 | 52 | 52 |
| `tokio::sync::Semaphore` | 289 | 334 | 184 | 516 |
| `lease`, before | 327 (299) | 491 (455) | 98 | 336 (343) |
| `lease`, now | 299 (283) | 490 (438) | **66** | 319 (326) |
| stack for `enter`: a semaphore and a map of keys, one mutex / sixty-four | 366 / 374 | 381 / 386 | 468 / 211 | 693 / 623 |
| `enter`, before | 489 (477) | 499 (483) | 471 (474) | 394 (403) |
| `enter`, now | **373 (352)** | 508 (487) | **108 (109)** | 417 (419) |
| stack for `submit`: a permit and a spawned task, oneshot / handle | 444 / 428 | 390 / 529 | 292 / 275 | 747 / 518 |
| `submit`, before, task driver / combining | 661 / 496 | 610 / 493 | 836 / 784 | 665 / 601 |
| `submit`, now, task driver / combining | 657 / **412** | 617 / 492 | 838 / 685 | 663 / 614 |
| `submit`, a dispatch any thread may call (hidden) | 404 | 486 | **271** | 613 |

Brackets are the combining driver. The rows that are not the pool's are from the build of the
tree as merged; in the build of `1967e3d` they read within 4% of that, but for the one-task
column, which moves more than that by itself.

- **`lease`** was at parity with one task and ahead with sixteen. A thread-local change takes
  a slot for each of sixteen tasks from 98 ns to 66.
- **`enter`** reaches its stack with one task and beats it with a slot for each, now that a
  caller with nothing left to decide leads at once. With four slots for sixteen it was ahead
  already, and pays a few percent for the path it tries and does not take.
- **`submit`** reaches its stack with one task the same way, under the combining driver. With
  a slot for each it does so only if several threads may call the dispatch closure at once,
  which the public driver does not allow yet: the last row is a hidden constructor.
- **Two tasks for one slot** is not reached by any of the three.
- **On one worker** the semaphore wins wherever a request has to wait: its mutex is only
  expensive when contended. The table is under [one worker](#one-worker).

The cells with sixteen tasks repeat within 1 to 2% between runs. The cells with one and two
tasks move 5 to 10%, the bare loop as much as any (258 to 303 ns with one task, over the
seven runs of both builds), so a difference there counts only if a one-worker row or a
single-thread row in `words` shows it too.

## What was merged

Seven commits, each measured against `1967e3d` in alternating runs. Figures are medians, on
four workers unless it says otherwise; each commit's message has the runs and their spread.

| Commit | What it does | What it bought |
|---|---|---|
| counters for the cost study, behind `--cfg probe` | Counts passes, rings, wakes and leases per thread. Nothing without the cfg. | The counts below. |
| bench rows for the floors, and for what a user would stack up | `bare`, `baton`, `stack: flight`, `stack: oneshot`, `stack: join`, `spawn, join`, and rows that switch a part of a pool row off. | The comparisons below. |
| the slot a thread gives back is the one it tries next | One thread-local store beside the release. | `lease` 16/16: 98 to 69 on that commit alone. A lease with room, alone on a thread, pays the store: half a nanosecond to a nanosecond. |
| a thread keeps a home in four arenas, not two | A pool's requests and slots are numbered two apart and threw each other's home out. | `enter` through the scheduler, alone on a thread: 84.2 to 75.3. `enter` that leads at once, 16/16: 153 to 111. |
| an entry with nothing left to decide leads at once | With room, nothing queued at its urgency or above, and no trip open for its key, the caller takes its slot and leads: no trip, no pass, no wake. | `enter` 1/1: 489 to 373. 16/16: 471 to 108. |
| a submission with nothing left to decide is dispatched by its caller | The same for work that shares nothing, under the driver whose callers may call the dispatch. | `submit`, combining, 1/1: 496 to 412. 16/16: 784 to 685, and 271 with a dispatch any thread may call. |
| a submission looks at the ledger before it takes from it | One load, and no add that would be undone. | `submit`, combining, 16/4: 648 back to 616, against 598 before the study, in the same runs. |

## Where the time went

Counts are per operation, from the counting build (`counted.sh`); nanoseconds are from the
ordinary build, in the study's own sets of three alternating runs, which agree with the seven
above within the spread. "Before" is `1967e3d`; "direct" is a request that took the new path. Worker
parks per operation are the same within noise for every row, the bare loop included: 0.05 to
0.35 with one task, 0.06 to 0.15 with two, 0.00 to 0.07 with sixteen. So the sleeping
scheduler task does not make workers park.

**One task, and two tasks for one slot.** No wake crosses workers in any row.

| row | 1/1 ns | wakes / polls / passes / driver wakes | 2/1 ns | wakes / polls / passes / driver wakes |
|---|---:|---|---:|---|
| `bare`, the loop with no primitive | 291 | 1 / 1 / – / – | 141 | 1 / 1 / – / – |
| semaphore | 291 | 1 / 1 / – / – | 338 | 2 / 2 / – / – |
| `baton`, a lock-free fair permit | 286 | 1 / 1 / – / – | 288 | 2 / 2 / – / – |
| `lease` | 306 | 1 / 1 / 0 / 0 | 455–509 | 2 / 3 / 1 / 1 |
| stack: flight | 371 | 1 / 1 / – / – | 388 | 2 / 2 / – / – |
| `enter`, before | 483–529 | 2 / 3 / 1 / 1 | 488–497 | 2 / 3 / 1 / 1 |
| `enter`, direct | 345–367 | 1 / 1 / 0 / 0 | 489–516 | as before |
| `spawn, join`, no pool and no permit | 454 | 1 / 3 / – / – | 330 | 1 / 3 / – / – |
| stack: oneshot | 457 | 1 / 3 / – / – | 389 | 1.8 / 3.8 / – / – |
| `submit`, task driver | 664 | 1 / 5 / 2 / 2 | 615 | 1 / 5 / 2 / 2 |
| `submit`, combining, before | 491 | 1 / 3 / 2 by callers / 0 | 498 | 1 / 3 / 2 by callers / 0 |
| `submit`, direct | 407–413 | 1 / 3 / 0 / 0 | 492–500 | 1 / 3 / 1.8 / 0, 13% direct |

**Sixteen tasks.** Wall ns an operation; with four busy workers the processor time an
operation is about four times that, and is given in brackets where it was read.

| row | 16/16 ns (CPU) | wakes / crossed / polls / passes / steals | 16/4 ns (CPU) | wakes / crossed / polls / passes / steals |
|---|---:|---|---:|---|
| `bare` | 52 (237–290) | 1 / 0.19 / 1 / – / 0.17 | 52 | the same |
| semaphore | 187 (793) | 1 / 0.29 / 1 / – / 0.25 | 512 (1829, 599 in the kernel) | 2 / 0.02 / 2 / – / 0.02 |
| `baton` | 64 (360) | 1 / 0.20 / 1 / – / 0.19 | 215 (908) | 2 / 0 / 2 / – / 0 |
| `lease`, before | 98 (424) | 1 / 0.22 / 1 / 0 / 0.21 | 338 (600) | 2 / 0.05 / 2.9 / 0.96 / 0.05 |
| stack: flight, one mutex / sixty-four | 467 / 210 (1480 / 1031) | 1 / 0.35 / 1 / – / 0.31 | 696 / 621 (2402) | 2 / 0 / 2 / – / 0 |
| `enter`, before | 471 (1408) | 2 / 0.73 / 2.3 / 0.43 / 0.47 | 402 (747) | 2 / 0.07 / 2.9 / 0.96 / 0.07 |
| `enter`, direct | 111 (619) | 1 / 0.31 / 1 / 0 / 0.30 | 414–426 | as before |
| stack: oneshot | 291 (1340) | 1 / 0 / 3 / – / 0.40 | 738 (2719) | 2 / 0.48 / 4 / – / 0.48 |
| `submit`, task driver | 841 (2320) | 1 / 0.49 / 3.5 / 0.85 / 0.77 | 661 (1370) | 1 / 0.15 / 4.6 / 1.72 / 0.32 |
| `submit`, direct, a shared dispatch | 262 (1206) | 1 / 0 / 3 / 0 / 0.41 | 649 | 1 / 0.18 / 3 / 1.73 / 0.40 |

### One worker

`WORKERS=1`, so ns an operation is processor time an operation. Medians of three alternating
runs, before and as merged.

| | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| `bare` / semaphore / `baton` | 136 / 144 / 135 | 80 / 167 / 157 | 28 / 37 / 30 | 27 / 79 / 70 |
| `lease` | 156 → 144 | 246 → 236 | 49 → 38 | 162 → 152 |
| stack: flight | 185 | 210 | 72 | 118 |
| `enter` | 259 → 176 | 263 → 263 | 155 → 69 | 180 → 177 |
| stack: oneshot / join | 234 / 238 | 260 / 268 | 117 / 122 | 166 / 172 |
| `submit`, task driver | 324 → 322 | 329 → 328 | 206 → 203 | 237 → 242 |
| `submit`, combining | 279 → 222 | 290 → 286 | 165 → 107 | 202 → 197 |

The rows with no pool in them read 3 to 4% lower in the merged build's one-task column than
in the other's, so read that column's gains less that much.

### The questions the study started from

1. **Each column's floor.** `bare` is 291 / 141 / 52 / 52 on four workers and 141 / 82 / 28 /
   27 on one. The column with one task measures the lone task's `yield_now`: the semaphore
   and the lease sit within 15 ns of `bare` there.
2. **The counts.** The tables above. One surprise: under the combining driver nobody combines
   in the lease and enter loops. A give-back rings first, as a ringer that runs on, so the
   request behind it finds the bell rung already.
3. **The fair comparison for `enter` and `submit`.** Rows now: `stack: flight`, with its map
   behind one mutex or sixty-four, `stack: oneshot` and `stack: join`, with `spawn, join` and
   `baton` as controls.
4. **Two tasks for one slot.** One more poll, the driver's, and one pass an operation. On one
   worker the gap to `baton` is 70 to 90 ns, which is the pool's own work per handover: 86 ns
   alone on a thread against the baton's 16. It splits as queue 13, admit and block 28, give
   back 7, retire, grant and wake 32, polls 6. On four workers the same handover reads 120 to
   170 ns over the semaphore, and the other 40 to 90 could not be put on any count. They
   are on one now, and it is the runtime's: see
   [two states of the runtime](#two-states-of-the-runtime).
5. **`enter` with a slot for each.** It had no fast path. Every entry queued, was polled
   twice, and was granted by a wake from the driver's worker that another worker then stole:
   0.73 crossed wakes and 0.47 steals an operation. One worker shows the part that is the
   pool's own: 153 against a lease's 48.
6. **`submit` dearer with a slot for each than with four for sixteen.** More trips in flight
   means more stealing: 0.77 steals and 2320 ns of processor time an operation against 0.32
   and 1370. Runners are spawned from the driver's worker and must be stolen, where the
   user's stack spawns on the caller's own, with no crossed wake at all. On one worker the
   order turns round, 205 against 238.

## The floor

- **Nobody waits** (1/1, 16/16): `bare`, and the fast path's own work on top. A counted
  permit behind one shared word costs two contended read-modify-writes: `baton` 64, `lease`
  66. That is the floor short of permits kept per thread. `enter` adds a request record, a
  claim of its key and, keyed, one clock read: 99 with no key, 108 with one. `submit` adds a
  spawn and a wake back: `spawn, join` is 197, and `submit` with a dispatch any thread may
  call 271.
- **Somebody waits** (2/1, 16/4): `baton`, 288 and 215 on four workers, 158 and 70 on one.
  With one scheduler ordering the waiters, each acquire that waits costs at least a push, a
  pop and a seat, and each release a grant: a pass for every request that waits, 0.96 passes
  an operation at 16/4. Getting under that means a releaser that can see a waiter without
  the scheduler. A lease has that now; see [a waiter of one](#a-waiter-of-one).

## Left to harden

Most pressing first. Three things have come off the list since the study. The waker's wait is
gone: a finisher that finds another still waking the caller of the same request index leaves
word for it to wake again, and goes. `spawn_combining` takes a dispatch any thread may
call, so the row the tables above call hidden is the combining driver's own. And a
completion the system takes off its processor no longer stalls retirement, which was first
on this list: see [what has ended](#what-has-ended).

And one thing the study left unbuilt is built, for leases: [a waiter of one](#a-waiter-of-one).
With two tasks for one slot a lease is handed its slot by whoever gives it back: 336 to 346 ns
against 443 to 445 before, in five alternating runs in which the semaphore read 334 to 338.
Items 9 to 14 are what that left.

1. **`Departure::trip` is zero** for a submission its caller dispatched. A dispatch closure
   that keys anything by the trip sees it. `slot` and `leader` are as before.
2. **The scheduler's side is not under loom.** The three new words are: a key's slot in
   `flights` (two models), the lease word's direct states (two), and the waker. What the
   scheduler does on adopting a departure is tested pass by pass (eight tests in `enter.rs`),
   by a script that rides, promotes and drops a ticket under both drivers and compares, and
   by callers doing all three at once on four workers.
3. **A key that falls back to the scheduler stays there** for as long as its task re-enters
   before the pass that retires its last trip, because the scheduler still holds the key.
   With the slot hint the benches stopped triggering it, and the mechanism is still there.
   See [handing a granted trip over](#not-built). Callers that share a key trigger it all
   the time: item 4.
4. **Callers that share a key all go through the scheduler, and a stack built on a
   semaphore is ahead of them.** No bench row had callers sharing a key, so what a join of
   a direct departure costs had tests and no number. The `pairs` rows have two tasks to a
   key: see [two tasks to a key](#two-tasks-to-a-key). With a slot for every task `enter`
   reads 532 ns an operation where it reads 112 with a key for each task, and the stacks
   107 to 350. Not built: a caller that finds its key in flight under a leader that left
   on its own joins that leader with no pass, on a list the leader closes as it finishes;
   and a key that goes back to its callers when its trip ends with nobody behind it.
5. **A fast path that is tried and not taken costs.** With four slots for sixteen tasks
   `enter` pays 3 to 9% keyed and 1 to 4% with no key. Builds with parts switched off put
   about 9 ns of the keyed cell on the attempt and 17 on the scheduler's hold and unhold of
   the key, and leave about 9 unplaced. A look at the ledger first takes the attempt's part
   back and costs more than it gives where there is room, 114 ns to 127 at 16/16, so `enter`
   does not look and `submit` does. Not tried: a word off the ledger's line that says
   something waits, and a thread that stops trying for a while after it fails.
6. **A driver written outside the crate gets no direct path.** `Pool::hand_clock` is
   `pub(crate)`, called by the three drivers here.
7. **A ride costs half a nanosecond more, alone on a thread.** 19.1 ns to 19.7 for a ride of
   a request in flight, in seven alternating runs, and it comes with the commit that lets an
   entry lead at once, which a ride never goes near. Inlining `finish`, which that commit
   moved and gave another caller, does not take it back: 19.6. Not broken down further.
8. **Comments on the direct paths are working comments**, true but not yet read as a whole.
9. **A waiter of one is a lease's alone.** An entry or a submission that is the only thing
   waiting is still seated, granted and retired: with two tasks for one slot `enter` reads
   486 to 488 against 382 to 385 for a semaphore and a map of keys. See [not built](#not-built).
10. **Under the thread driver a lease seldom writes itself in.** It may only while the
    scheduler sleeps with nothing rung, and `driver::spawn`'s thread spins between passes,
    for 2 to 50 microseconds, so under callers in a closed loop it never sleeps. Each waiter
    is pushed, and the pass leaves it in the place for one or hands it a slot: no trip and
    nothing to retire, but a pass for each handover. A third state of the bell, set by a
    thread that spins with nothing to do, would let a lease tell that from a pass under way.
    The tokio drivers do not spin.
11. **What the place costs everything else, alone on a thread.** A give-back loads the
    waiter's word before the slot goes back and after: 9.0 ns to 9.8 for a lease with room and
    its give-back. A pass loads it once, and each entry's lease word once: 45.9 to 47.6 for a
    submission scheduled and completed, 20.3 to 21.4 for a ride of a request in flight. A lease
    through the scheduler in a pool with no driver, which can use none of it,
    77.3 to 84.1; an entry that leads at once, 80.5 to 84.7 keyed and 61.7 to 65.2 with no
    key. Five alternating runs against the commit before; these rows move 3 ns with a
    build's layout alone, and with functions and blocks aligned the first two read 9.0 to
    10.0 and 45.6 to 45.8 on an earlier form of the change. With sixteen tasks on four
    workers none of it shows: `lease` 66.7 before and after with a slot for each and 323.9 to 326.3 with four.
12. **A waiter no give-back can serve brings a pass for each one that tries.** A lease that
    waits alone for another weight than the holders' is told of to the scheduler by every
    give-back that cannot hand it the slot, and the pass hands it one or leaves it where it
    was. Seated, it would be rung for only when a slot could serve it.
13. **Loom explores by the last access to each word.** A thread's read of a word ahead of
    its own write to it hides that write's race with another thread's earlier read. Two
    mutants of the rule that keeps a waiter of one in the order it came survived for that
    reason, while the waiter read a stamp out of the word it was about to compare-and-swap;
    every move on that word is now one instruction from a word already known, and both are
    caught. A model that passes is only as good as the mutants it has been shown to catch:
    `lease.rs`'s six for the waiter of one catch seven, and the older words' models have
    not all been put to that. And one instruction is shipped that is not the one modelled,
    for the same reason: a put on the pile of what has ended reads the top first by a load,
    and under loom by a `fetch_or` of no bits. With the load the model of two putters and
    the taker ran 36 executions, and with the other 328,739. Any first guess is a right one
    there, since the compare-and-swap that follows checks it.
14. **Two leases with the scheduler keep each other there.** A lease the scheduler seats
    waits on a trip with its rank marked, and the lease that comes next finds the mark and
    is seated behind it. With two tasks for one slot, each asking again as soon as it has
    given the slot back, that is every handover through a pass for as long as both keep
    asking, where a lease that waits alone is handed its slot by whoever gives it back. A
    pass that seated a lease it could have left alone was a way in, seen three times in
    1,340 runs of two tasks on two processors: a slot went back between two of its looks.
    It looks again now, and judges by the word that refused it: none in 4,000 runs. The
    state itself is as it was, for a pool that has had two leases waiting at once, until a
    moment when none waits. Not built: a pass that finds one lease waiting on a trip, and
    nothing else to order, takes it back off the trip and leaves it in the place for one.
15. **Under `spawn_combining` a dispatch that owns a handle to its pool keeps the pool.**
    The pool keeps the dispatch, since any caller may call it, so a dispatch that answers
    and completes there and then, with a handle of its own, makes a ring of the two, and
    neither is ever freed. Found on 2026-11-12 by the tokio driver's tests under Miri, with
    a second ring that was the driver's own and is gone: the pool kept its ring closure,
    the closure the lock, the lock the scheduler, and the scheduler the pool, so no pool
    that driver had driven was freed, whatever its dispatch owned. The task now takes its
    scheduler out of the lock as it ends. Not built, for the first: a dispatch that is
    handed the pool it is called for, `Fn(&Pool<P, A>, Departure)`, and so owns nothing,
    which changes every driver's signature; or a weak handle for it to hold, which costs
    each call an add and a subtract on a word all callers share. Until one is built the
    tokio drivers' tests run under Miri with leaks ignored: five of them have such a
    dispatch.
16. **With one task or two, the runtime's state decides more than the pool does.** A run
    in which no worker sleeps on tokio's driver reads 35 to 70 ns an operation more, on
    every row, and the pool's rows are in such runs more often than a semaphore's: see
    [two states of the runtime](#two-states-of-the-runtime). Not known: what puts a run
    there, and whether the wake the pool's task takes for each pass is part of it.

### What has ended

A trip's completion took a ticket in a ring and published it two stores later. A thread the
system took off its processor between the two held the front of the ring, and the scheduler
could retire nothing behind it. Slots still went round, since a completion gives its slot
back itself, but each finished request kept its place in the table until that thread ran
again, and a caller that needed a place was told `Full`. Found on 2026-11-12 with eight busy
threads beside four workers on eight cores: sixteen tasks leasing three slots filled a table
of sixty-four, with 50 to 56 retired entries behind an unpublished front each of the three
times it was caught, after 12 to 49 rounds of 2,000 leases a task. It needed less: two of
the tokio driver's tests on two processors, with nothing else running, were told `Full` in
one round of 300, each of the two times that was tried, and in one of nine beside two busy
threads. A dump of one showed 62 places of a table of sixty-four held by leases given back
and not yet retired.

Now whoever ends a trip puts it on a pile, `queue::Pile`: one read of the top, one
compare-and-swap, and between them, when the pile is not empty, one store to a place of its
own. The scheduler takes the pile whole by one swap. A thread caught before its
compare-and-swap has put nothing yet, and holds up nobody. None in the same 300 rounds, run
turn about with the ring's; none in 150 runs of the whole suite on two processors; and none
in 4,000 runs of two tasks handing one slot to each other.

What it costs, in five alternating runs against the commit before. Alone on a thread, a
submission scheduled and completed, sixty-four at a time, reads 47.2 ns before and 48.4
after, and a lease queued, granted by a pass and given back 83.6 and 81.9, which is what a
build's layout moves those rows. With sixteen tasks for four slots on four workers a lease
reads 324.6 and 325.2, an entry 417.6 and 426.5, and a submission 675.3 and 654.5; with a
slot for each task nothing moves.

Three things about the pile's form keep it there, each measured against the pile without
it: sixteen tasks submitting to four slots, 663 ns a request as it is, and 693 with the ring
in the same tree. The value at the bottom of the pile is in the top word whole, so a pile
of one costs whoever puts it and the scheduler the top's line and no other: 680 with every
value in a place. A pass takes the pile once, and what ends meanwhile waits for the next:
689 with a second look at the top. And a put reads the top first by a load: 675 by a read
that writes, and for one thread putting while another takes, 50 ns a value against 14.

### Two tasks to a key

Every other row for keyed work gives each task a key of its own, so nothing is shared and
every caller leads: those rows read what a key costs. The `pairs` rows, added on 2026-11-12,
have two tasks to each key, so a caller finds its key in flight about as often as not, and
then waits for that flight's answer in place of running the work. Seven runs in one sitting,
with the rows for a key each beside them:

| tasks / slots | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|
| **A key for each task** | | | |
| `stack: flight` | 416 | 457 | 701 |
| `stack: flight, sharded` | 420 | 213 | 718 |
| `crate: asyncband flight` | 407 | 451 | 865 |
| `enter` | 514 | 112 | 435 |
| `enter`, combining | 511 | 112 | 447 |
| **Two tasks to a key** | | | |
| `stack: flight, pairs` | 230 | 350 | 340 |
| `stack: flight, sharded, pairs` | 230 | 107 | 277 |
| `crate: asyncband flight, pairs` | 237 | 305 | 390 |
| `enter, pairs` | 441 | 532 | 416 |
| `enter, pairs`, combining | 425 | 526 | 414 |

Sharing halves the work, and the stacks read lower for it in every column. The pool reads
lower by a sixth with two tasks for one slot, the same with four slots for sixteen, and
nearly five times higher with a slot for every task, where a key for each task never meets
the scheduler.

The counts for `enter, pairs` with a slot for every task, an operation: 0.010 leave on
their own, 0.034 are adopted, and 0.96 are admitted by the scheduler, half as leaders it
grants a trip and half as members it seats, in 0.50 passes. So the adoption itself is
rare. What the row reads is the scheduler's own path for a key, all the time: once a
request has come to share a key the scheduler holds the key until the pass that retires
the key's last trip (item 3), and two tasks that ask again as soon as they have their
answer are back before that pass. A flight then costs a pass, a grant and three wakes of
its callers' tasks, 1.7 of them across workers, about a microsecond for its two callers,
where the stack's second caller takes a lock and waits on a cell.

### Two states of the runtime

With one task or two, a row is one of two numbers, by a state of tokio's runtime that a run
is in or is not. A task that yields parks its worker for no time. If another worker sleeps
on tokio's own driver, the one for timers and I/O, that costs nothing. If none does, the
worker that yields takes the driver and polls it, 0.5 to 0.9 times an operation, and the
operation reads 35 to 70 ns more. Found on 2026-11-12, by the counting build's
`driver_poll0`, in eight runs with two tasks for one slot:

| | another worker sleeps on the driver | the worker that yields polls it | runs that polled |
|---|---:|---:|---:|
| `semaphore` | 310 to 342 | 377 to 381 | 2 of 8 |
| `baton` | 292 to 315 | 334 to 349 | 2 of 8 |
| `stack: flight` | 389 to 423 | 457 to 466 | 2 of 8 |
| `lease` | 348 to 355 | 367 to 410 | 5 of 8 |
| `enter` | 514 to 523 | 570 to 606 | 5 of 8 |
| `enter`, combining | 517 to 519 | 567 to 599 | 6 of 8 |

So the first two columns of every table here are a mix of the two, and a median over runs
is whichever state more of them were in. The pool's rows were in the second more often than
the semaphore's in that sample, and `enter` in another ten runs nine times. That is the
40 to 90 ns of question 4: state for state, `enter` is 514 to 523 against 389 to 423 for a
semaphore and a map of keys, and 570 to 606 against 457 to 466.

Not known: what puts a run in one state or the other, and why the pool's rows fall in the
second more often. One thing that moves it is known. The bench makes a pool for each round
and drops it after, and under `spawn_combining` that pool leaked until the task was made to
take its scheduler with it (item 15). With the pool freed, `enter, combining` polled in
three runs of eight; with it leaked again behind a switch, in none of eight, and in nine
alternating runs it read 542 ns (510 to 583) freed and 514 (509 to 519) leaked, against 511
(510 to 514) on the commit before. What the pool and its driver do for an operation is the
same in all three, count for count.

### Not built

Estimates, each with what it rests on.

- **Handing a granted trip over.** When the scheduler grants a keyed trip with one member to
  a caller that leads it, it could swap its hold on the key for the leader's claim and keep
  no trip, so the leader ends alone. Perhaps 10 to 20 ns off each keyed operation that
  waited, from the 17 ns the hold and unhold cost and the 14 ns the retire costs alone on a
  thread, and it ends the stickiness above.
- <a id="a-waiter-of-one"></a>**A waiter of one, for entries and submissions.** Built for
  leases on 2026-11-12. A lease that finds no room, the scheduler asleep and no rank marked
  writes itself into one word; whoever gives a slot back hands it that slot, count and all;
  and the scheduler, of a lease that is all that waits, hands it a slot with no trip or
  leaves it in that word, so a pool with one waiter at a time comes to rest there whatever
  went before. With three tasks for two slots, 6,800 to 8,100 of 8,100 waits are handed on;
  before the scheduler kept that rule too, 33 to 146 were, since a slot held on a trip is
  the scheduler's to take back. An entry would need more: whoever hands it the slot makes it
  the leader of a departure, which for a keyed entry means claiming the key's flight slot
  and stamping when it left, and a member that joins meanwhile is the scheduler's to seat.
  A submission would need a dispatch any thread may call, which the combining driver has
  and the others do not.

## Ruled out

- **Whoever gives a slot back admits the next.** Measured as the releaser passing under the
  combining driver's mutex, which is within 4 ns a pass of a word that claims the scheduler's
  role. It gained where the driver's poll was the cost, `enter` 1/1 combining 502 to 455 and
  `lease` 2/1 483 to 473, and lost where callers have work of their own, `lease` 16/4 350 to
  375 and `enter` 16/4 with no key 357 to 385. Taking the driver's poll away buys little,
  because a second pass inline takes its place.
- **The sleeping scheduler task makes workers park.** Parks an operation are the same for
  every row.
- **Runners kept by the pool.** Fed by a channel they are slower on one worker, 278 against
  205 at 16/16, and faster on four, 671 against 841, only because they stay where they are.
  A caller that dispatches gets that for nothing: its runner is spawned on its own worker.
- **Where tokio puts the pool's wakes.** A worker's wake lands in its own LIFO slot. Beyond
  the one more poll, no count tells the pool from what it is read against at 2/1.
- **A look at the ledger before every attempt.** See 6 above. For `submit` alone it stays:
  it gives back 32 to 39 ns with four slots for sixteen tasks, and costs 7 to 9 in 264 with a
  slot for each when any thread may dispatch, and 21 in 48 when that dispatch completes the
  trip inline, with no runner.

## Where parity is not reached

- **Two tasks for one slot, `enter` and `submit`.** `enter` 486 to 488 against 382 to 385;
  `submit` 493 to 617 against 396 through a oneshot, though the combining driver is ahead
  of the stack that answers through a task's handle, 533. One scheduler ordering the
  waiters costs 70 to 90 ns a handover on one worker and 100 to 170 on four. A lease is
  handed its slot instead, and reads 323 to 330 against the semaphore's 318.
- **One worker, whatever waits.** With four slots for sixteen tasks, `lease` 152 against 79,
  `enter` 177 against 118, `submit` 197 against 166 to 172.
- **`submit` with a slot for every task, under the drivers that are public.** 685 to 838
  against 275 to 292.
- **`submit` with four slots for sixteen, against the stack that answers through a handle.**
  614 to 663 against 518.
- **A key costs `enter` a clock read.** 108 against 99 with no key, with a slot for each.

## Measuring

The rules the study went by:

- Compare against a copy of the commit you started from, in alternating runs, and give the
  spread between runs with the median.
- Read a difference under about 15% on a `models` row as code layout until a single-thread
  row in `words` shows it too. The semaphore row has none of this crate's code in it and
  has moved 4 to 17% between two builds.
- A number is not explained until a measurement explains it. Add rows that do the same work
  on both sides, and break a difference down by switching parts off.
- The scheduler's hot path is sensitive to inlining: a second call site for `seat`,
  `seat_ride`, `follow` or `lease::take` shows up in `words`.
- Keep `-C target-feature=+lse`, and run nothing else heavy meanwhile, loom least of all.

The scripts:

```sh
mkdir /tmp/base && git archive 1967e3d | tar -x -C /tmp/base
cp benches/models.rs benches/words.rs /tmp/base/benches/   # the same rows on both sides

# Trees run alternately: medians, least and most, and the last tree's over the first's.
benches/study/ab.py --runs 7 base=/tmp/base new=.
benches/study/ab.py --runs 5 --bench words base=/tmp/base new=.
WORKERS=1 benches/study/ab.py --runs 3 base=/tmp/base new=. -- "=lease" "=enter"

# One tree built several ways, to switch a part off behind a cfg for the length of a measurement.
benches/study/variants.py --runs 5 base@/tmp/base plain off=x_no_attempt -- "=enter" 16/4

# The counts: --cfg probe, against a copy of tokio 1.54.1 patched to count.
benches/study/counted.sh "=enter" 16/16

# With the crates a user would reach for in the same loop: --cfg rivals, beside a build without.
benches/study/variants.py --runs 7 --features tokio,tower plain rivals=rivals -- crate lease
```

A base from before `spawn_combining` took a dispatch any thread may call still builds these
rows; its `dispatch, combining` rows measure a dispatch one thread calls at a time.

# Can gateline cost what a tokio semaphore costs?

A study of where a request's time goes, made on 2026-11-11 against commit `17cdf6e`, on the
8-core aarch64 Linux machine the top-level README's figures come from. What it measured with
is in this tree: the rows of `benches/workloads.rs` and `benches/primitives.rs`, the counters behind
`--cfg gateline_probe`, and the scripts beside this file. What it found worth having is in the
commits after `17cdf6e`. This file is the findings, and the list of what is left to harden.

The question: one admission decision does the work of a semaphore, a priority queue, a
single-flight group and a batcher. Can the pool offer those at the cost of a
`tokio::sync::Semaphore`, or of the stack a user would otherwise build from one?

## The answer

For `acquire` and `enter`: yes with a slot for every task, yes with one task, and with four
slots for sixteen tasks they are ahead of what they are read against. For `submit`: yes with
one task under the combining driver; with four slots for sixteen it beats one stack and
trails the other; with a slot for every task only when any thread may call the dispatch
closure, which is not public yet. With two tasks for one slot, no, for all three: every
handover goes through the scheduler, and nothing merged here changes that. (Two of those
have changed since; see [left to harden](#left-to-harden).)

Four workers, ns an operation, medians of seven alternating runs of the tree as merged
against a copy of `17cdf6e`. Columns are tasks / slots.

| | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| the loop with nothing in it | 282 | 140 | 52 | 52 |
| `tokio::sync::Semaphore` | 289 | 334 | 184 | 516 |
| `acquire`, before | 327 (299) | 491 (455) | 98 | 336 (343) |
| `acquire`, now | 299 (283) | 490 (438) | **66** | 319 (326) |
| stack for `enter`: a semaphore and a map of keys, one mutex / sixty-four | 366 / 374 | 381 / 386 | 468 / 211 | 693 / 623 |
| `enter`, before | 489 (477) | 499 (483) | 471 (474) | 394 (403) |
| `enter`, now | **373 (352)** | 508 (487) | **108 (109)** | 417 (419) |
| stack for `submit`: a permit and a spawned task, oneshot / handle | 444 / 428 | 390 / 529 | 292 / 275 | 747 / 518 |
| `submit`, before, task driver / combining | 661 / 496 | 610 / 493 | 836 / 784 | 665 / 601 |
| `submit`, now, task driver / combining | 657 / **412** | 617 / 492 | 838 / 685 | 663 / 614 |
| `submit`, a dispatch any thread may call (hidden) | 404 | 486 | **271** | 613 |

Brackets are the combining driver. The rows that are not the pool's are from the build of the
tree as merged; in the build of `17cdf6e` they read within 4% of that, but for the one-task
column, which moves more than that by itself.

- **`acquire`** was at parity with one task and ahead with sixteen. A thread-local change takes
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
single-thread row in `primitives` shows it too.

## What was merged

Seven commits, each measured against `17cdf6e` in alternating runs. Figures are medians, on
four workers unless it says otherwise; each commit's message has the runs and their spread.

| Commit | What it does | What it bought |
|---|---|---|
| counters for the cost study, behind `--cfg gateline_probe` | Counts ticks, notifications, wakes and acquires per thread. Nothing without the cfg. | The counts below. |
| bench rows for the floors, and for what a user would stack up | `bare`, `baton`, `stack: flight`, `stack: oneshot`, `stack: join`, `spawn, join`, and rows that switch a part of a pool row off. | The comparisons below. |
| the slot a thread gives back is the one it tries next | One thread-local store beside the release. | `acquire` 16/16: 98 to 69 on that commit alone. An acquire with room, alone on a thread, pays the store: half a nanosecond to a nanosecond. |
| a thread keeps a home in four slabs, not two | A pool's requests and slots are numbered two apart and threw each other's home out. | `enter` through the scheduler, alone on a thread: 84.2 to 75.3. `enter` that leads at once, 16/16: 153 to 111. |
| an entry with nothing left to decide leads at once | With room, nothing queued at its priority or above, and no group open for its key, the caller takes its slot and leads: no group, no tick, no wake. | `enter` 1/1: 489 to 373. 16/16: 471 to 108. |
| a submission with nothing left to decide is dispatched by its caller | The same for work that shares nothing, under the driver whose callers may call the dispatch. | `submit`, combining, 1/1: 496 to 412. 16/16: 784 to 685, and 271 with a dispatch any thread may call. |
| a submission looks at the pool status before it takes from it | One load, and no add that would be undone. | `submit`, combining, 16/4: 648 back to 616, against 598 before the study, in the same runs. |

## Where the time went

Counts are per operation, from the counting build (`counted.sh`); nanoseconds are from the
ordinary build, in the study's own sets of three alternating runs, which agree with the seven
above within the spread. "Before" is `17cdf6e`; "direct" is a request that took the new path. Worker
parks per operation are the same within noise for every row, the bare loop included: 0.05 to
0.35 with one task, 0.06 to 0.15 with two, 0.00 to 0.07 with sixteen. So the sleeping
scheduler task does not make workers park.

**One task, and two tasks for one slot.** No wake crosses workers in any row.

| row | 1/1 ns | wakes / polls / ticks / driver wakes | 2/1 ns | wakes / polls / ticks / driver wakes |
|---|---:|---|---:|---|
| `bare`, the loop with no primitive | 291 | 1 / 1 / – / – | 141 | 1 / 1 / – / – |
| semaphore | 291 | 1 / 1 / – / – | 338 | 2 / 2 / – / – |
| `baton`, a lock-free fair permit | 286 | 1 / 1 / – / – | 288 | 2 / 2 / – / – |
| `acquire` | 306 | 1 / 1 / 0 / 0 | 455–509 | 2 / 3 / 1 / 1 |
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

| row | 16/16 ns (CPU) | wakes / crossed / polls / ticks / steals | 16/4 ns (CPU) | wakes / crossed / polls / ticks / steals |
|---|---:|---|---:|---|
| `bare` | 52 (237–290) | 1 / 0.19 / 1 / – / 0.17 | 52 | the same |
| semaphore | 187 (793) | 1 / 0.29 / 1 / – / 0.25 | 512 (1829, 599 in the kernel) | 2 / 0.02 / 2 / – / 0.02 |
| `baton` | 64 (360) | 1 / 0.20 / 1 / – / 0.19 | 215 (908) | 2 / 0 / 2 / – / 0 |
| `acquire`, before | 98 (424) | 1 / 0.22 / 1 / 0 / 0.21 | 338 (600) | 2 / 0.05 / 2.9 / 0.96 / 0.05 |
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
| `acquire` | 156 → 144 | 246 → 236 | 49 → 38 | 162 → 152 |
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
   and the acquire sit within 15 ns of `bare` there.
2. **The counts.** The tables above. One surprise: under the combining driver nobody combines
   in the acquire and enter loops. A give-back notifies the scheduler first, as a notifier
   that runs on, so the request behind it finds the scheduler notified already.
3. **The fair comparison for `enter` and `submit`.** Rows now: `stack: flight`, with its map
   behind one mutex or sixty-four, `stack: oneshot` and `stack: join`, with `spawn, join` and
   `baton` as controls.
4. **Two tasks for one slot.** One more poll, the driver's, and one tick an operation. On one
   worker the gap to `baton` is 70 to 90 ns, which is the pool's own work per handover: 86 ns
   alone on a thread against the baton's 16. It splits as queue 13, attach and block 28, give
   back 7, retire, grant and wake 32, polls 6. On four workers the same handover reads 120 to
   170 ns over the semaphore, and the other 40 to 90 could not be put on any count. They
   are on one now, and it is the runtime's: see
   [two states of the runtime](#two-states-of-the-runtime).
5. **`enter` with a slot for each.** It had no fast path. Every entry queued, was polled
   twice, and was granted by a wake from the driver's worker that another worker then stole:
   0.73 crossed wakes and 0.47 steals an operation. One worker shows the part that is the
   pool's own: 153 against an acquire's 48.
6. **`submit` dearer with a slot for each than with four for sixteen.** More groups in flight
   means more stealing: 0.77 steals and 2320 ns of processor time an operation against 0.32
   and 1370. Runners are spawned from the driver's worker and must be stolen, where the
   user's stack spawns on the caller's own, with no crossed wake at all. On one worker the
   order turns round, 205 against 238.

## The floor

- **Nobody waits** (1/1, 16/16): `bare`, and the fast path's own work on top. A counted
  permit behind one shared word costs two contended read-modify-writes: `baton` 64, `acquire`
  66. That is the floor short of permits kept per thread. `enter` adds a request record, a
  claim of its key and, keyed, one clock read: 99 with no key, 108 with one. `submit` adds a
  spawn and a wake back: `spawn, join` is 197, and `submit` with a dispatch any thread may
  call 271.
- **Somebody waits** (2/1, 16/4): `baton`, 288 and 215 on four workers, 158 and 70 on one.
  With one scheduler ordering the waiters, each acquire that waits costs at least a push, a
  pop and an attach, and each release a grant: a tick for every request that waits, 0.96 ticks
  an operation at 16/4. Getting under that means a releaser that can see a waiter without
  the scheduler. An acquire has that now; see [a sole waiter](#a-sole-waiter).

## Left to harden

Most pressing first. Three things have come off the list since the study. The waker's wait is
gone: a finisher that finds another still waking the caller of the same request index leaves
word for it to wake again, and goes. `spawn_combining` takes a dispatch any thread may
call, so the row the tables above call hidden is the combining driver's own. And a
completion the system takes off its processor no longer stalls retirement, which was first
on this list: see [what has ended](#what-has-ended).

And one thing the study left unbuilt is built, for acquires: [a sole waiter](#a-sole-waiter).
With two tasks for one slot an acquire is handed its slot by whoever gives it back: 336 to 346 ns
against 443 to 445 before, in five alternating runs in which the semaphore read 334 to 338.
Items 9 to 14 are what that left.

And items 3 and 4 are built: [a flight in a word](#a-flight-in-a-word). Callers that share
a key join the key's flight with no tick, and a key no longer sticks to the scheduler. With
two tasks to a key and a slot for every task `enter` reads 79 ns where it read 539, and the
stacks 103 to 350.

1. **`Dispatch::group` is zero** for a submission its caller dispatched. A dispatch closure
   that keys anything by the group sees it. `slot` and `leader` are as before.
2. **The scheduler's side is not under loom.** The three new words are: a key's slot in
   `flights` (six models, and one in `acquire.rs` for what a leader does with its list), the
   grant word's direct states (two), and the waker. What the scheduler does with a key's
   slot is not modelled: a reservation, a request joined to a flight on its caller's behalf, a
   reserved slot given to the request being attached, a follower put beside the request it
   follows, a lost flight led again. It is tested tick by tick in `enter.rs`, by a script
   that follows, promotes and drops a ticket under both drivers and compares, and by callers
   doing all of it at once on four workers.
3. **A key that falls back to the scheduler stays there.** Built, on 2026-11-13: the
   scheduler reserves a key only while a group of its own is open for it, and a slot its reservation
   shows empty goes to the request it is attaching, which leads the key's next flight. See
   [a flight in a word](#a-flight-in-a-word). What is left of it: a request that comes too
   late to join a flight leads a group of the scheduler's beside it, and the key is the
   scheduler's until that group is retired.
4. **Callers that share a key all go through the scheduler, and a stack built on a
   semaphore is ahead of them.** No bench row had callers sharing a key, so what a join of
   a direct dispatch costs had tests and no number. The `pairs` rows have two tasks to a
   key: see [two tasks to a key](#two-tasks-to-a-key). With a slot for every task `enter`
   reads 532 ns an operation where it reads 112 with a key for each task, and the stacks
   107 to 350. Built, on 2026-11-13: a caller that finds its key in flight joins the
   leader with no tick, on a list the leader closes as it finishes, and a key goes back
   to its callers. See [a flight in a word](#a-flight-in-a-word), and
   [where parity is not reached](#where-parity-is-not-reached) for the two cells that
   still trail.
5. **A fast path that is tried and not taken costs.** With four slots for sixteen tasks
   `enter` pays 3 to 9% keyed and 1 to 4% with no key. Builds with parts switched off put
   about 9 ns of the keyed cell on the attempt and 17 on the scheduler's reserve and unreserve of
   the key, and leave about 9 unplaced. A look at the pool status first takes the attempt's part
   back and costs more than it gives where there is room, 114 ns to 127 at 16/16, so `enter`
   does not look and `submit` does. Not tried: a word off the pool status's line that says
   something waits, and a thread that stops trying for a while after it fails.
6. **A driver written outside the crate gets no direct path.** `Pool::hand_clock` is
   `pub(crate)`, called by the three drivers here.
7. **A follower costs half a nanosecond more, alone on a thread.** 19.1 ns to 19.7 for a follower of
   a request in flight, in seven alternating runs, and it comes with the commit that lets an
   entry lead at once, which a follower never goes near. Inlining `finish`, which that commit
   moved and gave another caller, does not take it back: 19.6. Not broken down further.
8. **Comments on the direct paths are working comments**, true but not yet read as a whole.
9. **A sole waiter is an acquire's alone.** Built on 2026-11-13 for an entry that leads its
   key's flight: with two tasks for one slot `enter` reads 403 where it read 532, against
   392 for a semaphore and a map of keys. See
   [a leader that waits as the sole waiter](#a-leader-that-waits-as-the-sole-waiter). An
   entry with no key and a submission that is the only thing waiting are still attached,
   granted and retired: see [not built](#not-built).
10. **Under the thread driver an acquire seldom writes itself in.** It may only while the
    scheduler sleeps and is not notified, and `driver::spawn`'s thread spins between ticks,
    for 2 to 50 microseconds, so under callers in a closed loop it never sleeps. Each waiter
    is pushed, and the tick leaves it in the sole waiter's place or hands it a slot: no group and
    nothing to retire, but a tick for each handover. A third park state, set by a
    thread that spins with nothing to do, would let an acquire tell that from a tick under way.
    The tokio drivers do not spin.
11. **What the place costs everything else, alone on a thread.** A give-back loads the
    waiter's word before the slot goes back and after: 9.0 ns to 9.8 for an acquire with room and
    its give-back. A tick loads it once, and each entry's grant word once: 45.9 to 47.6 for a
    submission scheduled and completed, 20.3 to 21.4 for a follower of a request in flight.
    An acquire through the scheduler in a pool with no driver, which can use none of it,
    77.3 to 84.1; an entry that leads at once, 80.5 to 84.7 keyed and 61.7 to 65.2 with no
    key. Five alternating runs against the commit before; these rows move 3 ns with a
    build's layout alone, and with functions and blocks aligned the first two read 9.0 to
    10.0 and 45.6 to 45.8 on an earlier form of the change. With sixteen tasks on four
    workers none of it shows: `acquire` 66.7 before and after with a slot for each and 323.9
    to 326.3 with four.
12. **A waiter no give-back can serve brings a tick for each one that tries.** An acquire that waits
    as the sole waiter for another weight than the holders' is told of to the scheduler by every
    give-back that cannot hand it the slot, and the tick hands it one or leaves it where it
    was. If it were attached, the scheduler would be notified for it only when a slot could
    serve it.
13. **Loom explores by the last access to each word.** A thread's read of a word ahead of
    its own write to it hides that write's race with another thread's earlier read. Two
    mutants of the rule that keeps a sole waiter in the order it came survived for that
    reason, while the waiter read a stamp out of the word it was about to compare-and-swap;
    every move on that word is now one instruction from a word already known, and both are
    caught. A model that passes is only as good as the mutants it has been shown to catch:
    `acquire.rs`'s six for the sole waiter catch seven, and the older words' models have
    not all been put to that. And one instruction is shipped that is not the one modelled,
    for the same reason: a put on the stack of what has ended reads the top first by a load,
    and under loom by a `fetch_or` of no bits. With the load the model of two pushers and
    the consumer ran 36 executions, and with the other 328,739. Any first guess is a right one
    there, since the compare-and-swap that follows checks it.
14. **Two acquires with the scheduler keep each other there.** An acquire the scheduler attaches
    waits in a group with its rank marked, and the acquire that comes next finds the mark and
    is attached behind it. With two tasks for one slot, each asking again as soon as it has
    given the slot back, that is every handover through a tick for as long as both keep
    asking, where an acquire that waits as the sole waiter is handed its slot by whoever
    gives it back. A tick that attached an acquire it could have left as the sole waiter was
    a way in, seen three times in 1,340 runs of two tasks on two processors: a slot went
    back between two of its looks. It looks again now, and judges by the word that rejected
    it: none in 4,000 runs. The state itself is as it was, for a pool that has had two
    acquires waiting at once, until a moment when none waits. Not built: a tick that finds
    one acquire waiting in a group, and nothing else to order, takes it back off the group
    and leaves it in the sole waiter's place.
15. **Under `spawn_combining` a dispatch that owns a handle to its pool keeps the pool.**
    The pool keeps the dispatch, since any caller may call it, so a dispatch that responds
    and completes there and then, with a handle of its own, makes a ring of the two, and
    neither is ever freed. Found on 2026-11-12 by the tokio driver's tests under Miri, with
    a second ring that was the driver's own and is gone: the pool kept its notify closure,
    the closure the lock, the lock the scheduler, and the scheduler the pool, so no pool
    that driver had driven was freed, whatever its dispatch owned. The task now takes its
    scheduler out of the lock as it ends. Not built, for the first: a dispatch that is
    handed the pool it is called for, `Fn(&Pool<Req, Res>, Dispatch)`, and so owns nothing,
    which changes every driver's signature; or a weak handle for it to hold, which costs
    each call an add and a subtract on a word all callers share. Until one is built the
    tokio drivers' tests run under Miri with leaks ignored: five of them have such a
    dispatch.
16. **With one task or two, the runtime's state decides more than the pool does.** A run
    in which no worker sleeps on tokio's driver reads 35 to 70 ns an operation more, on
    every row, and the pool's rows are in such runs more often than a semaphore's: see
    [two states of the runtime](#two-states-of-the-runtime). Not known: what puts a run
    there, and whether the wake the pool's task takes for each tick is part of it.

### What has ended

A group's completion took a position in a ring and published it two stores later. A thread the
system took off its processor between the two held the front of the ring, and the scheduler
could retire nothing behind it. Slots still went round, since a completion gives its slot
back itself, but each finished request kept its place in the table until that thread ran
again, and a caller that needed a place was told `Full`. Found on 2026-11-12 with eight busy
threads beside four workers on eight cores: sixteen tasks acquiring three slots filled a table
of sixty-four, with 50 to 56 retired entries behind an unpublished front each of the three
times it was caught, after 12 to 49 rounds of 2,000 acquires a task. It needed less: two of
the tokio driver's tests on two processors, with nothing else running, were told `Full` in
one round of 300, each of the two times that was tried, and in one of nine beside two busy
threads. A dump of one showed 62 places of a table of sixty-four held by permits given back
and not yet retired.

Now whoever ends a group puts it on a stack, `queue::Stack`: one read of the top, one
compare-and-swap, and between them, when the stack is not empty, one store to a place of its
own. The scheduler takes the stack whole by one swap. A thread caught before its
compare-and-swap has put nothing yet, and holds up nobody. None in the same 300 rounds, run
turn about with the ring's; none in 150 runs of the whole suite on two processors; and none
in 4,000 runs of two tasks handing one slot to each other.

What it costs, in five alternating runs against the commit before. Alone on a thread, a
submission scheduled and completed, sixty-four at a time, reads 47.2 ns before and 48.4
after, and an acquire queued, granted by a tick and given back 83.6 and 81.9, which is what a
build's layout moves those rows. With sixteen tasks for four slots on four workers an acquire
reads 324.6 and 325.2, an entry 417.6 and 426.5, and a submission 675.3 and 654.5; with a
slot for each task nothing moves.

Three things about the stack's form keep it there, each measured against the stack without
it: sixteen tasks submitting to four slots, 663 ns a request as it is, and 693 with the ring
in the same tree. The value at the bottom of the stack is in the top word whole, so a stack
of one costs whoever puts it and the scheduler the top's line and no other: 680 with every
value in a place. A tick takes the stack once, and what ends meanwhile waits for the next:
689 with a second look at the top. And a put reads the top first by a load: 675 by a read
that writes, and for one thread putting while another takes, 50 ns a value against 14.

### Two tasks to a key

Every other row for keyed work gives each task a key of its own, so nothing is shared and
every caller leads: those rows read what a key costs. The `pairs` rows, added on 2026-11-12,
have two tasks to each key, so a caller finds its key in flight about as often as not, and
then waits for that flight's response in place of running the work. Seven runs in one sitting,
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
their own, 0.034 are adopted, and 0.96 are attached by the scheduler, half as leaders it
grants a group and half as members it attaches, in 0.50 ticks. So the adoption itself is
rare. What the row reads is the scheduler's own path for a key, all the time: once a
request has come to share a key the scheduler keeps the key reserved until the tick that retires
the key's last group (item 3), and two tasks that ask again as soon as they have their
response are back before that tick. A flight then costs a tick, a grant and three wakes of
its callers' tasks, 1.7 of them across workers, about a microsecond for its two callers,
where the stack's second caller takes a lock and waits on a cell.

All of that is as it was on 2026-11-12. The next section is what was built for it.

### A flight in a word

Built on 2026-11-13, for items 3 and 4. A key's flight is kept in the key's slot of
`flights`, in one word: who leads, the list of who has joined, how many keys the scheduler
reserves there, whether the leader still waits for a slot of the pool and at what priority, and
fourteen bits of the key's hash. A second word says when the flight left.

- A caller that finds its key in flight judges the flight by that word, and puts itself on
  the list by one compare-and-swap from the word it judged. A flight that has left is
  joined within the policy's coalesce window; a flight that waits, by a caller no more urgent
  than its leader.
- The leader closes the list in the instruction that frees the slot, and responds to
  and wakes each request on it.
- A leader that finds no room keeps its flight, and waits with the scheduler in a group
  that is only its place in the queue. A more urgent request for the key goes to the
  scheduler, which joins it and moves the flight up. (Since then a leader that is all
  that waits is handed its slot with no tick: [below](#a-leader-that-waits-as-the-sole-waiter).)
- The scheduler reserves a key only while a group of its own is open for it. A flight its
  reservation shows is joined on the request's behalf. A slot its reservation shows empty is
  given to the request being attached, which leads the key's next flight.
- A flight lost with requests that have joined goes to the scheduler whole, under a
  reservation taken before its slot is freed.

Seven alternating runs against `82fb8b1`, four workers, ns an operation: the median, and
for the tree as built the least and the most. The stacks' rows are from the same runs of
the same tree. `fours` has four tasks to a key and `herd` has every task on one; with two
tasks all three are two tasks on one key.

| tasks / slots | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|
| **A key for each task** | | | |
| `stack: flight` | 412 | 456 | 788 |
| `stack: flight, sharded` | 434 | 213 | 668 |
| `enter`, before | 525 | 113 | 437 |
| `enter`, now | 488 (463 to 532) | 111 (109 to 116) | 392 (388 to 396) |
| `enter`, combining, before | 535 | 113 | 446 |
| `enter`, combining, now | 525 (488 to 548) | 112 (109 to 116) | 404 (400 to 406) |
| **Two tasks to a key** | | | |
| `stack: flight, pairs` | 226 | 350 | 360 |
| `stack: flight, sharded, pairs` | 216 (210 to 246) | 103 (100 to 138) | 278 (267 to 304) |
| `enter, pairs`, before | 424 | 539 | 430 |
| `enter, pairs`, now | 226 (223 to 252) | 79 (78 to 82) | 310 (301 to 312) |
| `enter, pairs`, combining, before | 416 | 532 | 428 |
| `enter, pairs`, combining, now | 246 (222 to 251) | 81 (78 to 87) | 319 (316 to 322) |
| **Four tasks to a key** | | | |
| `stack: flight, fours` | 217 | 341 | 334 |
| `stack: flight, sharded, fours` | 214 | 184 | 179 |
| `enter, fours`, before | 425 | 484 | 457 |
| `enter, fours`, now | 226 (219 to 249) | 159 (158 to 160) | 158 (158 to 160) |
| `enter, fours`, combining, before | 416 | 470 | 446 |
| `enter, fours`, combining, now | 224 (216 to 230) | 159 (157 to 163) | 159 (159 to 163) |
| **Every task on one key** | | | |
| `stack: flight, herd` | 219 (195 to 237) | 131 (129 to 134) | 130 (129 to 133) |
| `enter, herd`, before | 424 | 332 | 330 |
| `enter, herd`, now | 237 (210 to 250) | 135 (134 to 136) | 135 (133 to 137) |
| `enter, herd`, combining, before | 416 | 305 | 305 |
| `enter, herd`, combining, now | 225 (223 to 248) | 135 (134 to 136) | 134 (133 to 135) |

With callers sharing a key the pool is ahead of both stacks with a slot for every task and
two or four tasks to a key, and with four slots for sixteen and four to a key. With two
tasks for one slot it is within the runs' spread of them. It trails in two places: two
tasks to a key with four slots for sixteen, 310 against 278 for the map in sixty-four
parts, and every task on one key, 135 against 130 to 131. With a key for each task and
four slots for sixteen it reads 437 to 392, since the scheduler no longer reserves and
unreserves the key of each entry it attaches (item 5).

The counting build, for `enter, pairs` with four slots for sixteen: 0.44 ticks and 0.37
wakes of the driver's task an operation, where the stack has neither. They are the leaders
that found no room: each is still attached, granted and retired by the scheduler.

What it costs alone on a thread, `primitives`, seven alternating runs, ns:

| | before | now |
|---|---:|---:|
| submit, schedule, complete | 48.0 | 46.1 |
| follow a request in flight | 21.2 | 21.5 |
| follow a waiting request | 70.0 | 68.5 |
| acquire handed over by a tick | 81.0 | 83.6 |
| enter, lead, finish, the caller ticking | 83.6 | 88.2 |
| the same with no key | 64.9 | 68.1 |
| enter, lead, finish, a driver's clock, no tick | 43.0 | 43.9 |
| the same with no key | 23.6 | 22.5 |
| enter, lead, another joins, finish, an operation | 777 | 41.3 |

An entry or an acquire that goes through the scheduler reads 3 to 5% more, 2.6 to 4.6 ns. It
is not placed: not the future's poll and not the size of what the scheduler keeps for a
request, by inspection, and these rows move 3 ns with a build's layout (item 11). With a
slot for every task on four workers nothing shows: `enter` 113 to 111.

What the pool decides is what it decided, with these exceptions:

- A request capped in how many it shares with (`with_max_batch_size`) neither leads nor joins
  a flight in the word, which keeps no count. The scheduler attaches it as before, and if it
  meets such a flight it leads a group of its own beside it, where before it followed.
- Whoever joins a flight is not among its leader's `Leader::members()`, also when it joined
  while the leader waited for a slot. Before, requests attached ahead of the dispatch were.
- A request too late for a flight makes its key the scheduler's until the group it then
  leads is retired.
- Two keys whose hashes share a slot and fourteen more bits: the second caller joins the
  first's list, is found to have another key as the flight ends, and is sent to the
  scheduler to be attached. It waits for a flight that was not its own, and gets no wrong
  response.
- A scheduler that finds a flight between its leader's claim and the moment the leader
  either has its slot or says it waits looks again a few times, and then leads a group
  beside it.

Thirty-three mutants of the protocol are each caught, by a loom model or a test: the list
is not in the tree. Two survived at first and were real. An end that left the moment of
dispatch standing let a caller join the next flight in the slot by the last one's moment,
which is why a waiting flight says so in the word. And a follower finished before its claim
on the leader's cell was counted, which no caller could reach and the model now asserts.

### A leader that waits as the sole waiter

Built on 2026-11-13, for item 9. The leader of a key's flight that finds no room waits
where an acquire does, in the pool's place for the sole waiter, and whoever gives a slot back
sends the flight off: the leader attached, the moment it left in its key's slot, the wait out
of its word, the grant. No push, no notification and no tick. The scheduler leaves a leader it
finds to be all that waits in that place too, as it leaves an acquire.

One thing moved for it. The priority a flight waits at, once a more urgent request has
joined it, was a note of the scheduler's; a leader that waits where no tick comes cannot
read that, so it is in the flight's word now, moved by the scheduler from a word it knows.
The tick that moves a flight up takes its leader out of the place and attaches it at that
priority, behind what waits there already, as a group that is moved up goes. A leader that
came to rest after that tick looked finds its word moved, and notifies the scheduler. Loom
caught the first form of that look, a load: each side wrote and then read, with nothing to
order the two, and both could miss. It is a `fetch_or` of no bits now, as the pool status's
look is.

Seven alternating runs against `ffea995`, four workers, the median with the least and the
most:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| `stack: flight` | 374 | 392 (386 to 442) | 450 | 703 |
| `stack: flight, sharded` | 359 | 392 (384 to 435) | 209 | 666 |
| `enter`, before | 376 (349 to 383) | 532 (478 to 536) | 109 | 390 (389 to 394) |
| `enter`, now | 351 (340 to 373) | 403 (371 to 424) | 109 | 393 (390 to 401) |
| `enter`, combining, before | 352 (309 to 385) | 516 (495 to 545) | 108 | 403 (400 to 406) |
| `enter`, combining, now | 366 (332 to 395) | 420 (373 to 424) | 110 | 421 (416 to 426) |
| `stack: flight, sharded, pairs` | 360 | 222 (215 to 232) | 103 | 265 (257 to 282) |
| `enter, pairs`, before | 358 | 248 (218 to 254) | 77 | 301 (298 to 304) |
| `enter, pairs`, now | 357 | 244 (212 to 251) | 78 | 315 (307 to 316) |
| `enter, pairs`, combining, before | 372 | 247 (230 to 257) | 77 | 309 (304 to 314) |
| `enter, pairs`, combining, now | 371 | 227 (212 to 249) | 77 | 326 (323 to 329) |

With two tasks for one slot and a key each, `enter` is within the runs' spread of the
stacks, where it was a third behind. A second sitting of the rows that moved read the
same: 497 to 385, and 510 to 372 under the combining driver.

It costs three cells, each in both sittings and in three builds, so it is not layout.
With four slots for sixteen tasks `enter` under the combining driver reads 403 to 421, and
with two tasks to a key 301 to 315, and 309 to 326 under the combining driver: 4 to 5%.
Not placed. One guess was measured and was wrong: that leaders take the place in turn and
are each taken out of it by the next one's tick. A count that kept the next eight leaders
out of the place, once a tick had taken one from it, changed none of the three cells. What
is left to try: the hand-over itself, which reads the clock for the moment the flight left
and is done by whoever gives the slot back, where a tick reads the clock once for all it
sends and may run on another worker.

Fifty mutants are caught now. Three more survived at first, and each was a test that was
missing: the moment a flight granted by a tick leaves, once the test that had covered it
came to hand its leader the slot with no tick; the order a flight that is moved up takes
at its new priority; and the leader's look, as a load, which only the model catches.

### A submission that waits unseen

Built on 2026-11-13. A submission that found no room woke the scheduler for a tick that
could only attach it to a group and leave the group waiting, and the slot it waited for woke
the scheduler again. Now a request the scheduler would only hold marks its own rank in the
pool status after it pushes, as the scheduler marks the rank of a group it leaves waiting, and
notifies nobody. Whoever gives back a slot the rank may take notifies the scheduler, as for
any rank the scheduler marked, and that one tick pops the request, attaches it and sends it
off. Each tick takes up the marks callers set before it looks at anything else, and clears
one only once nothing waits at its rank; as it clears one it looks at that rank's ring once
more, and notifies itself if a request is there, so a request that marked and pushed while
the tick ran is not slept beside. Loom has that, on the real rings:
`loom_a_request_that_marks_its_rank_and_does_not_notify_is_not_slept_beside`.

Only what the scheduler would do nothing for but hold until a slot comes, so that a tick
now and a tick then decide the same: interactive or critical work, which is neither timed
nor rejected; not exclusive; nothing that coalesces, which a group in flight may respond to; no
batch while the policy lets batches linger, whose linger counts from the tick that attaches the
first; work the policy takes; under a driver, with the exclusive state open and the
scheduler asleep. A caller whose own take of a slot was undone may owe the scheduler a
notification, and notifies it.

A pool the scheduler's last tick left with room is one in which a submission notifies the
scheduler without looking: the scheduler says which in a word of its own as a tick ends,
when it has changed. The first form looked at the park state and the pool status in every
submission, and the rows with a slot for every task read 2 to 7% more for it:
`dispatch, inline` 264 to 279.

Seven alternating runs against `8e4e5b7`, four workers, the median with the least and the
most:

| tasks / slots | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|
| `stack: oneshot` | 392 | 285 | 738 |
| `stack: join` | 534 | 268 | 519 |
| `dispatch`, before | 633 (620 to 650) | 842 (840 to 850) | 664 (653 to 678) |
| `dispatch`, now | 564 (554 to 590) | 852 (847 to 869) | 545 (534 to 548) |
| `dispatch, combining`, before | 506 (496 to 529) | 260 (259 to 263) | 619 (597 to 628) |
| `dispatch, combining`, now | 470 (464 to 496) | 265 (261 to 265) | 511 (505 to 521) |
| `dispatch, runners`, before | 581 (569 to 611) | 678 (675 to 679) | 593 (572 to 605) |
| `dispatch, runners`, now | 506 (474 to 535) | 684 (679 to 694) | 488 (479 to 504) |
| `stack: batcher` | 452 | 606 | 400 |
| `batch`, before | 666 (663 to 706) | 620 (618 to 630) | 463 (458 to 468) |
| `batch`, now | 607 (603 to 638) | 628 (626 to 638) | 456 (454 to 465) |

With four slots for sixteen tasks, under the combining driver, a submission is level with
the stack that responds through a task's handle, where it was a fifth behind. Nothing moved
outside the runs' spread with one task, nor in the rows for acquires.

What it costs is a look at the pool status for every tick, for the marks, and a word stored when
the pool fills or empties. `enter` with four slots for sixteen tasks, which ticks for
every leader that waits, reads 394 (389 to 399) to 404 (401 to 415), 2.5%. Alone on a
thread, `primitives`, seven alternating runs: an entry led
and finished by its caller's own ticks reads 86.1 to 89.2 ns, an acquire handed over by a
tick 84.4 to 86.6, and a submission 50.0 to 50.6, which is what these rows move with a
build's layout, though every row that ticks inline moved the same way. From callers'
threads to a scheduler thread nothing got worse: woken callers, one at a time, 431 to 417.

### A runner that finishes whom it was sent with

Built on 2026-11-13. A runner's `complete` put its group on the stack and notified the
scheduler, and the scheduler's next tick finished every member and woke it: a second tick
for every submission, after the one that sent it, and every caller woken from the
scheduler's worker. Now a runner finishes the members it was sent with and wakes them
itself, as a semaphore's releaser or a batcher's oneshot does, and leaves the group on the
stack for whatever tick comes next. It notifies the scheduler only if the scheduler has
something to do now: a rank marked that the slot lets through, the exclusive state, or an
acquire or a leader that waits as the sole waiter, which is what a permit given back
notifies the scheduler for; or a follower, taken by name, attached to the group after it
left, which the runner was not sent with. Such a follower joins on a list of its own, and
the first to join says so in the group's word, by a bit beside the progress field: the
runner's end and that join each move the word once, so one sees the other. Loom has it:
`loom_a_follower_that_joins_as_its_group_ends_is_seen_by_one_side`.

Whom the runner finishes is the pool's own record of the group as it left, never the
members a `Dispatch` names, which safe code can make up. A group still open to followers as
it leaves, which may take one by its key at any moment, is the scheduler's to finish, as
before; so the `pairs` rows under `submit` do not move. A group whose members are gone
stands until a tick retires it while their indices lead groups again, so a pool keeps a
group for every request and one for every slot (`groups_for` has why that is enough); a
pool too large for that keeps what it kept, and its scheduler finishes every member.

Seven alternating runs against `1000c17`, four workers, the median with the least and
the most:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| `stack: oneshot` | 444 | 398 | 286 | 734 |
| `stack: join` | 469 | 533 | 266 | 518 |
| `dispatch`, before | 675 (669 to 707) | 575 (567 to 582) | 849 (846 to 864) | 544 (534 to 555) |
| `dispatch`, now | 564 (478 to 582) | 472 (470 to 476) | 783 (777 to 791) | 589 (587 to 600) |
| `dispatch, combining`, before | 415 | 469 | 263 | 510 (503 to 515) |
| `dispatch, combining`, now | 413 | 464 | 264 | 627 (621 to 639) |
| `dispatch, runners`, before | 678 (670 to 701) | 514 (503 to 535) | 683 (679 to 689) | 487 |
| `dispatch, runners`, now | 494 (492 to 560) | 461 (451 to 478) | 555 (549 to 558) | 490 |
| `stack: batcher` | 493 | 458 | 606 | 400 |
| `batch`, before | 717 (705 to 739) | 606 (601 to 637) | 629 (627 to 638) | 458 (455 to 462) |
| `batch`, now | 610 (575 to 644) | 496 (488 to 507) | 524 (521 to 530) | 386 (385 to 390) |
| `batch`, combining, before | 556 | 522 | 625 (623 to 627) | 431 (429 to 438) |
| `batch`, combining, now | 543 | 527 | 523 (521 to 525) | 383 (381 to 385) |
| `stack: batcher, full` | 514 | 396 | 213 | 218 |
| `batch, full`, before | 725 (711 to 744) | 490 (483 to 516) | 285 | 288 |
| `batch, full`, now | 594 (555 to 622) | 456 (452 to 461) | 289 | 290 |

With a batch forming while its group waits for a slot, the pool is ahead of the hand-built
batcher with sixteen tasks, under either driver, where it trailed it. From callers'
threads to a scheduler thread, `primitives`: one caller 364 to 296 ns, woken callers 428 to
366, four callers 169 to 153.

It costs one cell a fifth, and three orderings of the runner's steps in three sittings
did not change that: under the combining driver, with four slots for sixteen tasks, a
submission reads 510 to 627, where the commit before the quiet push read 619, and under
the task driver 544 to 589. Not placed. The counting build, on a first form of this change
with its steps in the same order, has the same ticks and wakes an operation, about 0.2
more notifications that find a tick under way, and a third more processor time in workers that
search and steal. Waking the members after the notification, so that the tick
gives the slot away first, read 626; notifying the scheduler whatever the slot is wanted for
read 626 too. Alone on a thread, `primitives`, what ticks inline reads 1 to 4.6 ns more: a
submission 50.4 to 52.6, a follower of a request in flight 21.8 to 25.2, of a waiting
request 72.3 to 76.9; an entry 89.4 to 90.4.

One thing the pool does differently, and only in how: a keyed batch whose runner finished
it with nothing waiting for its slot notifies the scheduler for nobody, so the scheduler
keeps its key reserved until whatever tick comes next retires the group, and the next entry
for that key goes through that tick.

### An open batch

Built on 2026-11-13. While the policy lets a batch linger to grow, every request for it was
pushed and notified the scheduler, and a tick attached it to the batch and left the batch
waiting: a tick and a wake of the scheduler for each member, where the hand-built batcher's
task drains a channel it is already awake for. Now a batch the scheduler lets linger says so
in its key's word as the tick leaves it: the places it has left, its cap, and the priority
it waits at. A request that would only be attached to it takes a place there, by one
compare-and-swap after it pushes, and notifies nobody; whoever takes the last place notifies
the scheduler, since a full batch goes at once. Every tick takes those words back before it
looks at its rings, so whoever took a place is in a ring by then and is attached by that
tick, and says them again as it leaves a batch lingering. A batch says nothing with one
place left, since whoever takes it would notify the scheduler anyway, nor one whose weight
is capped, which the word has no room for. Loom has the place and the tick that takes the
word back, on the real rings:
`loom_a_request_that_joins_an_open_batch_and_does_not_notify_is_found_by_the_tick`.

The first form had every batched request look at its key's word, a line the scheduler moves
for every group of the key, and with one task or two, where no batch has two places to spare,
that cost 9 to 10% for nothing: `batch, full` 454 to 498 with two tasks for one slot. Now
the scheduler says whether any batch is open in a word of its own, stored as a tick ends
when it has changed, and a request looks at its key's word only when that says one may.

Seven alternating runs against `c34d3d9`, four workers, the median with the least and the
most:

| tasks / slots | 1 / 1 | 2 / 1 | 16 / 16 | 16 / 4 |
|---|---:|---:|---:|---:|
| `stack: batcher, full` | 547 | 400 | 214 | 221 |
| `batch, full`, before | 605 (568 to 620) | 456 (451 to 485) | 286 (280 to 309) | 285 (283 to 308) |
| `batch, full`, now | 600 (579 to 636) | 460 (458 to 466) | 232 (228 to 236) | 234 (230 to 241) |
| `batch, full`, combining, before | 543 | 484 (481 to 517) | 344 (340 to 367) | 347 (342 to 374) |
| `batch, full`, combining, now | 550 | 492 (490 to 495) | 239 (233 to 247) | 242 (239 to 250) |
| `stack: batcher` | 490 | 462 | 604 | 399 |
| `batch`, before | 614 | 492 (484 to 510) | 523 | 387 |
| `batch`, now | 619 | 502 (496 to 514) | 523 | 389 |

With sixteen tasks and batches lingering until full, the pool is within a tenth of the
hand-built batcher, where it was a third behind it under the task driver and three fifths
under the combining one. A batch that does not linger is not open, and its rows did not move
outside the runs' spread; nor did any row for acquires, entries or submissions that do not
batch.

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
| `acquire` | 348 to 355 | 367 to 410 | 5 of 8 |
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

- **Handing a granted group over.** Half built, on 2026-11-13. A leader that waits keeps
  its own claim on its key, and the scheduler takes no reservation for it, so the 17 ns of reserve
  and unreserve are gone and so is the stickiness: `enter` with four slots for sixteen reads
  437 to 392. The group it waits on is still granted and retired, 14 ns alone on a thread.
- **A leader handed its slot by whoever gives one back, when several wait.** With four
  slots for sixteen tasks and two to a key, 0.44 ticks an operation are left, one for
  each leader that waited. The stack's waiters queue on the semaphore and are handed a
  permit by the task that releases one. For the pool that is a queue of waiters a
  give-back can serve in the order the scheduler would have, which a sole waiter is the
  smallest case of.
- <a id="a-sole-waiter"></a>**A sole waiter, for entries and submissions.** Built for
  acquires on 2026-11-12. An acquire that finds no room, the scheduler asleep and no rank marked
  writes itself into one word; whoever gives a slot back hands it that slot, count and all;
  and the scheduler, of an acquire that is all that waits, hands it a slot with no group or
  leaves it in that word, so a pool with one waiter at a time comes to rest there whatever
  went before. With three tasks for two slots, 6,800 to 8,100 of 8,100 waits are handed on;
  before the scheduler kept that rule too, 33 to 146 were, since a slot held in a group is
  the scheduler's to take back. Built for an entry that leads its key's flight on
  2026-11-13: [a leader that waits as the sole
  waiter](#a-leader-that-waits-as-the-sole-waiter). An entry with no key would need whoever
  hands it the slot to make it the leader of a dispatch, as that one is made the leader of a
  flight that leaves. A submission would need a dispatch any thread may call, which the
  combining driver has and the others do not.

## Ruled out

- **Whoever gives a slot back attaches the next.** Measured as the releaser ticking under the
  combining driver's mutex, which is within 4 ns a tick of a word that claims the scheduler's
  role. It gained where the driver's poll was the cost, `enter` 1/1 combining 502 to 455 and
  `acquire` 2/1 483 to 473, and lost where callers have work of their own, `acquire` 16/4 350 to
  375 and `enter` 16/4 with no key 357 to 385. Taking the driver's poll away buys little,
  because a second tick inline takes its place.
- **The sleeping scheduler task makes workers park.** Parks an operation are the same for
  every row.
- **Runners kept by the pool.** Fed by a channel they are slower on one worker, 278 against
  205 at 16/16, and faster on four, 671 against 841, only because they stay where they are.
  A caller that dispatches gets that for nothing: its runner is spawned on its own worker.
- **Where tokio puts the pool's wakes.** A worker's wake lands in its own LIFO slot. Beyond
  the one more poll, no count tells the pool from what it is read against at 2/1.
- **A look at the pool status before every attempt.** See 6 above. For `submit` alone it stays:
  it gives back 32 to 39 ns with four slots for sixteen tasks, and costs 7 to 9 in 264 with a
  slot for each when any thread may dispatch, and 21 in 48 when that dispatch completes the
  group inline, with no runner.

## Where parity is not reached

From the sitting the README's table is from, on `112af7f`, unless a bullet says otherwise.

- **Two tasks for one slot, `submit`.** 475 against 374 through a oneshot; 468 under the
  combining driver, which is ahead of the stack that responds through a task's handle, 536.
  `enter` reads 418 to 422 against 405 to 424, level, where it read 486 to 488 against 382
  to 385 when this was written. An acquire is handed its slot, and reads 347 to 349 against
  the semaphores' 318 to 328.
- **One worker, whatever waits.** With four slots for sixteen tasks, `acquire` 152 against 79,
  `enter` 177 against 118, `submit` 197 against 166 to 172, when this was written.
- **`submit` with a slot for every task, under the task driver.** 784 against 266 to 283.
- **`submit` with four slots for sixteen, under the combining driver.** 630 against 587
  for the stack that responds through a task's handle; it was level, 510, before a runner
  finished its own members: [a runner that finishes whom it was sent
  with](#a-runner-that-finishes-whom-it-was-sent-with). Under the task driver it is ahead,
  580.
- **Batched reads with one task, or two for one slot.** `batch` 569 and 492 against the
  hand-built batcher's 522 and 461. A batch of one is a group of one, sent by a tick, where
  the batcher's task drains a channel.
- **Batched reads lingering until full.** `batch, full` 230 and 234 with sixteen tasks against
  212 and 221, and 582 and 459 with one and two against 514 and 398: the pool lets a
  batch linger by a tick that stamps it and a timer, and every member is still pushed, and attached
  by the tick that sends the batch off.
- **A key costs `enter` a clock read.** 109 against 99 with no key, with a slot for each.
- **Two tasks to a key, four slots for sixteen.** `enter` 312 against 272 for a semaphore
  and a map in sixty-four parts; ahead of the map behind one mutex, 339, and of
  `asyncband`, 389. The leaders that find no room still wait with the scheduler, and are
  attached, granted and retired by it, when more than one waits.
- **Every task on one key, read as level.** `enter` 134 against 144 for the stack in this
  sitting, and 135 against 130 to 131 in a sitting of another build; the stack's row moves
  that much between builds. Not broken down: fifteen of sixteen callers join one word, and
  the leader responds to and wakes each.

## Measuring

The rules the study went by:

- Compare against a copy of the commit you started from, in alternating runs, and give the
  spread between runs with the median.
- Read a difference under about 15% on a `workloads` row as code layout until a single-thread
  row in `primitives` shows it too. The semaphore row has none of this crate's code in it and
  has moved 4 to 17% between two builds.
- A number is not explained until a measurement explains it. Add rows that do the same work
  on both sides, and break a difference down by switching parts off.
- The scheduler's hot path is sensitive to inlining: a second call site for `attach`,
  `attach_follower`, `resolve_target` or `acquire::take` shows up in `primitives`.
- Keep `-C target-feature=+lse`, and run nothing else heavy meanwhile, loom least of all.

The scripts:

```sh
mkdir /tmp/base && git archive 17cdf6e | tar -x -C /tmp/base
cp benches/workloads.rs benches/primitives.rs /tmp/base/benches/   # the same rows on both sides

# Trees run alternately: medians, least and most, and the last tree's over the first's.
benches/study/ab.py --runs 7 base=/tmp/base new=.
benches/study/ab.py --runs 5 --bench primitives base=/tmp/base new=.
WORKERS=1 benches/study/ab.py --runs 3 base=/tmp/base new=. -- "=acquire" "=enter"

# One tree built several ways, to switch a part off behind a cfg for the length of a measurement.
benches/study/variants.py --runs 5 base@/tmp/base plain off=x_no_attempt -- "=enter" 16/4

# The counts: --cfg gateline_probe, against a copy of tokio 1.54.1 patched to count.
benches/study/counted.sh "=enter" 16/16

# With the crates a user would reach for in the same loop: --cfg gateline_baselines, beside a
# build without.
benches/study/variants.py --runs 7 --features tokio,tower plain baselines=gateline_baselines \
    -- crate acquire
```

A base from before `spawn_combining` took a dispatch any thread may call still builds these
rows; its `dispatch, combining` rows measure a dispatch one thread calls at a time.

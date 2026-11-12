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
handover goes through the scheduler, and nothing merged here changes that.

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
   170 ns over the semaphore, and the other 40 to 90 could not be put on any count.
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
  the scheduler; see [a waiter of one](#not-built).

## Left to harden

Most pressing first.

1. **The waker's wait.** A runner now finishes a request, so a request index has finishers
   on different threads, one after another, and the waker slot was built for one. A wake that
   found another under way used to leave the wake to it, and loom finds the wake that loses.
   The merged answer is a spin: the second wake waits for the first to let go. It trades the
   README's "takes no lock" under the combining driver, and a runner preempted inside a wake
   stalls whoever finishes that index next, the scheduler included. The answer to ship is a
   bit the second wake leaves for the first, which then wakes again: nobody waits. It is
   modelled by `two_wakers_and_a_poller` as it stands, plus a model for a bit left after its
   holder has gone. The four-worker stress test does not stand guard here: with the wait
   taken out it passed 12 runs of 12, so only the loom model does.
2. **A completion preempted mid-push stalls retirement.** A trip's completion takes a ticket
   in the retired ring and publishes it two stores later. A thread the system takes off its
   processor between the two holds the front of the ring, and the scheduler can retire
   nothing behind it. Slots still go round, since a completion gives its slot back itself,
   but each finished request keeps its place in the table until that thread runs again, and
   a caller that needs a place is told `Full`. Found on 2026-11-12 with eight busy threads
   beside four workers on eight cores: sixteen tasks leasing three slots filled a table of
   sixty-four, with 50 to 56 retired entries behind an unpublished front each of the three
   times it was caught, after 12 to 49 rounds of 2,000 leases a task. The bench loops ask
   again on `Full`, and so must any caller. Not built: a list of retired trips that a
   completion joins by one compare-and-swap and the scheduler takes whole by one swap, which
   has no such window.
3. **Who may call the dispatch.** `spawn_combining` takes `FnMut + Send` and keeps it behind
   its mutex, which a caller only tries. With a slot for each of sixteen tasks half the
   submissions find it taken and queue: 685 ns where a dispatch any thread may call reads
   271. `spawn_shared` takes `Fn + Send + Sync` and is hidden. Shipping it means changing
   `spawn_combining`'s bound or adding a constructor: a decision about the public surface.
4. **`Departure::trip` is zero** for a submission its caller dispatched. A dispatch closure
   that keys anything by the trip sees it. `slot` and `leader` are as before.
5. **The scheduler's side is not under loom.** The three new words are: a key's slot in
   `flights` (two models), the lease word's direct states (two), and the waker. What the
   scheduler does on adopting a departure is tested pass by pass (eight tests in `enter.rs`),
   by a script that rides, promotes and drops a ticket under both drivers and compares, and
   by callers doing all three at once on four workers.
6. **A key that falls back to the scheduler stays there** for as long as its task re-enters
   before the pass that retires its last trip, because the scheduler still holds the key.
   With the slot hint the benches stopped triggering it, and the mechanism is still there.
   See [handing a granted trip over](#not-built).
7. **The adoption path has tests and no number.** No bench row has callers sharing a key, so
   what a join of a direct departure costs is not measured.
8. **A fast path that is tried and not taken costs.** With four slots for sixteen tasks
   `enter` pays 3 to 9% keyed and 1 to 4% with no key. Builds with parts switched off put
   about 9 ns of the keyed cell on the attempt and 17 on the scheduler's hold and unhold of
   the key, and leave about 9 unplaced. A look at the ledger first takes the attempt's part
   back and costs more than it gives where there is room, 114 ns to 127 at 16/16, so `enter`
   does not look and `submit` does. Not tried: a word off the ledger's line that says
   something waits, and a thread that stops trying for a while after it fails.
9. **A driver written outside the crate gets no direct path.** `Pool::hand_clock` is
   `pub(crate)`, called by the three drivers here.
10. **A ride costs half a nanosecond more, alone on a thread.** 19.1 ns to 19.7 for a ride of
   a request in flight, in seven alternating runs, and it comes with the commit that lets an
   entry lead at once, which a ride never goes near. Inlining `finish`, which that commit
   moved and gave another caller, does not take it back: 19.6. Not broken down further.
11. **Comments on the direct paths are working comments**, true but not yet read as a whole.

### Not built

Estimates, each with what it rests on.

- **Handing a granted trip over.** When the scheduler grants a keyed trip with one member to
  a caller that leads it, it could swap its hold on the key for the leader's claim and keep
  no trip, so the leader ends alone. Perhaps 10 to 20 ns off each keyed operation that
  waited, from the 17 ns the hold and unhold cost and the 14 ns the retire costs alone on a
  thread, and it ends the stickiness above.
- <a id="a-waiter-of-one"></a>**A waiter of one.** A request that finds no room and nothing
  queued publishes itself in one word; whoever gives a slot back grants to it directly; the
  scheduler adopts it when a second waiter comes. For `lease` with two tasks for one slot
  that would be the baton's cost and two to four read-modify-writes, within about 10% of the
  semaphore. It rests on the `baton` row. The riskiest thing here: a new shared word, the
  share and weight checks on the releaser's side, models with three parties, and keys make
  it harder.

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
- **A look at the ledger before every attempt.** See 8 above. For `submit` alone it stays:
  it gives back 32 to 39 ns with four slots for sixteen tasks, and costs 7 to 9 in 264 with a
  slot for each when any thread may dispatch, and 21 in 48 when that dispatch completes the
  trip inline, with no runner.

## Where parity is not reached

- **Two tasks for one slot, all three.** `lease` 438 to 490 against the semaphore's 334;
  `enter` 487 to 508 against 381 to 386; `submit` 492 to 617 against 390 through a oneshot,
  though the combining driver is ahead of the stack that answers through a task's handle,
  529. One scheduler ordering the waiters costs 70 to 90 ns a handover on one worker and 100
  to 170 on four.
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

A base from before the commit that lets a caller dispatch has no `spawn_shared`: take the two
`shared` rows out of its copy of `benches/models.rs`.

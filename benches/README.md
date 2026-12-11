# Benchmarks

## Against other crates

The comparisons are a crate of their own, [`compare/`](../compare), so that building gateline never builds the crates it is compared with. There are three benches, one for each thing gateline can stand in for:

| Bench | gateline's | is compared with |
|---|---|---|
| `semaphores` | `Pool::acquire` | the semaphores of `tokio`, `async-lock`, `asyncband` and `saa` |
| `tower_resilience` | the tower layers `Admit` and `Share` | tower's `ConcurrencyLimit`, and the layers of `tower-resilience`, alone and stacked |
| `dataloader` | `Pool::batch` | the `dataloader` crate's `Loader` |

```sh
cargo bench -p gateline-compare                                    # all three
cargo bench -p gateline-compare --bench semaphores                 # one bench
cargo bench -p gateline-compare --bench semaphores -- "one thread" # one table
cargo bench -p gateline-compare --bench semaphores -- --list       # the tables' names
```

A bench prints one table for each workload. Every row of a table runs the same loop, and the table's first line says what the loop is. A word after `--` runs only the tables whose names contain it.

### Reading a table

```
== a limit: 16 tasks, 16 slots ==
   16 tasks at once on 4 threads and a slot for each: calls overlap and none waits.

                                    ns/op    least to most   it adds   against gateline
   the service alone                 64.6     55.4 to 73.8
 > gateline: Admit                   94.5    89.7 to 101.2      30.0
   tower: ConcurrencyLimit          257.1   216.0 to 273.3     192.5   6.4x slower
```

- **ns/op** is nanoseconds for one operation, the median of seven rounds. Lower is better.
- **least to most** is the fastest and slowest of those rounds.
- **it adds** is the row's time less the first row's, which is the same loop with nothing in it. Tables without such a row leave the column empty.
- **against gateline** compares what each row adds with what gateline's row (marked `>`) adds. It says *about the same* when the two rows' rounds overlap, whatever their medians, or when the two are within 5% of each other.

The `dataloader` tables have one more column, how many lookups each query answered. The `stacks` tables of `tower_resilience` add one layer on each line, built two ways, and show what each stack adds and what its last layer added.

`ROUNDS`, `OPS` and `WORKERS` in the environment change the number of rounds, the operations in a round, and the runtime's threads.

## gateline alone

[`primitives.rs`](primitives.rs) times each operation of the crate by itself, on one thread and on several, and counts what it allocates:

```sh
cargo bench --bench primitives --features internals
cargo bench --bench primitives --features internals -- "acquire with room"
```

To set two commits beside each other, see [`study/ab.py`](study/ab.py). What is known to be slow or unfinished is listed in [`study/README.md`](study/README.md).

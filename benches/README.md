# Benchmarks

## vs other crates

The comparison benches are their own crate, [`compare/`](../compare), so building `gateline` never builds the crates it is compared with. There are three benches, one per thing `gateline` replaces:

| Bench | gateline | vs |
|---|---|---|
| `semaphores` | `Pool::acquire` | the semaphores in `tokio`, `async-lock`, `asyncband`, and `saa` |
| `tower_resilience` | the `Admit` and `Share` tower layers | tower's `ConcurrencyLimit` and the `tower-resilience` layers, alone and stacked |
| `dataloader` | `Pool::batch` | the `dataloader` crate's `Loader` |

```sh
cargo bench -p gateline-compare                                  # everything
cargo bench -p gateline-compare --bench semaphores               # one bench
cargo bench -p gateline-compare --bench semaphores -- "1 thread" # one table
cargo bench -p gateline-compare --bench semaphores -- --list     # table names
```

Each bench prints one table per workload. Every row in a table runs the same workload, described on the table's first line. A word after `--` runs only the tables whose name contains it.

### Reading a table

```
== limit: 16 tasks, 16 slots ==
   16 tasks on 4 threads, 16 slots. Calls overlap, none wait.

                                   ns/op        min - max  overhead   vs gateline
   baseline (bare service)          64.6      55.4 - 73.8
 > gateline: Admit                  94.5     89.7 - 101.2      30.0
   tower: ConcurrencyLimit         257.1    216.0 - 273.3     192.5   6.4x slower
```

- **ns/op**: nanoseconds per operation, median of 7 rounds. Lower is better.
- **min - max**: the fastest and slowest round.
- **overhead**: the row's ns/op minus the baseline row's, which is the same loop with nothing in it. Empty in tables with no baseline.
- **vs gateline**: the row's overhead compared with the `gateline` row's (marked `>`). It reads *about the same* when the two rows' ranges overlap, whatever their medians, or when they are within 5%.

The `dataloader` tables add a lookups/query column. The `stacks` tables in `tower_resilience` add one layer per row, built both ways, and show the overhead of the whole stack and of the layer that row adds.

The `ROUNDS`, `OPS`, and `WORKERS` env vars set the number of rounds, the operations per round, and the runtime's threads.

## gateline alone

[`primitives.rs`](primitives.rs) is the microbenchmark: each operation in isolation, on one thread and on several, with allocation counts.

```sh
cargo bench --bench primitives --features internals
cargo bench --bench primitives --features internals -- "acquire with room"
```

To A/B two commits, see [`study/ab.py`](study/ab.py). Known slow paths and gaps are listed in [`study/README.md`](study/README.md).

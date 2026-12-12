//! gateline's tower layers vs tower's `ConcurrencyLimit` and the `tower-resilience` layers.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench tower_resilience
//! cargo bench -p gateline-compare --bench tower_resilience -- "1 caller"
//! cargo bench -p gateline-compare --bench tower_resilience -- --list
//! ```
//!
//! Every row wraps the same echo service and calls it the same way:
//! `service.ready().await?.call(key).await`.
//!
//! - **limit**: a concurrency limit. tower's `ConcurrencyLimit`, tower-resilience's
//!   `Bulkhead`, gateline's `Admit`.
//! - **single-flight**: a concurrency limit plus single-flight, where concurrent calls for
//!   the same key share one call of the service. tower-resilience's `Bulkhead` around its
//!   `Coalesce`, gateline's `Share`. The first three tables give every caller its own key so
//!   nothing is shared (measuring machinery overhead). The **hot-key** tables share 1 or 2 keys
//!   across 16 callers so requests actually coalesce, and report `calls/run` alongside `ns/op`.
//! - **stacks**: a tower-resilience stack built up one layer at a time vs the same stack with
//!   gateline's layer in place of the bulkhead (or of the bulkhead and the coalescing).
//!
//! Each runs three ways: 1 caller, which is the pure per-call overhead when nothing waits,
//! then 16 tasks on 16 slots (uncontended) and 16 tasks on 4 slots (contended).

use std::{
    convert::Infallible,
    fmt::Debug,
    hint::black_box,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
    time::Duration,
};

use gateline::{
    Pool,
    Submission,
    profile::Profile,
    tower::{
        AdmitLayer,
        ShareLayer,
    },
};
use gateline_compare::{
    Comparison,
    Measure,
    Pair,
    Round,
    Stacks,
    Table,
    alone,
    floor,
    gateline,
    ops,
    other,
    round,
    run,
    runtime,
    tasks,
};
use tokio::task::yield_now;
use tower::{
    Layer,
    Service,
    ServiceExt,
    limit::ConcurrencyLimitLayer,
    service_fn,
};
use tower_resilience::{
    bulkhead::BulkheadLayer,
    circuitbreaker::CircuitBreakerLayer,
    coalesce::CoalesceLayer,
    ratelimiter::RateLimiterLayer,
    timelimiter::TimeLimiterLayer,
};

/// The load on the service.
#[derive(Clone, Copy)]
enum Load {
    /// One caller making sequential calls: nothing ever waits.
    Alone,
    /// N concurrent tasks, each calling in a loop with its own key. The service yields once per
    /// call, like work that awaits I/O, so calls overlap.
    Tasks(u64),
    /// N concurrent tasks sharing `keys` hot keys (`1..=keys`) so concurrent calls coalesce.
    HotKeys { tasks: u64, keys: u64 },
}

/// The service every row wraps: it echoes the key it was called with.
fn echo(
    load: Load,
) -> impl Service<u64, Response = u64, Error = Infallible, Future: Send + 'static> + Clone + Send + 'static
{
    let yields = !matches!(load, Load::Alone);
    service_fn(move |key: u64| async move {
        if yields {
            yield_now().await;
        }
        Ok::<u64, Infallible>(key)
    })
}

/// Echo service that counts how many times the inner service was actually invoked.
fn echo_counted(
    runs: Arc<AtomicU64>,
) -> impl Service<u64, Response = u64, Error = Infallible, Future: Send + 'static> + Clone + Send + 'static
{
    service_fn(move |key: u64| {
        let runs = Arc::clone(&runs);
        async move {
            runs.fetch_add(1, Ordering::Relaxed);
            yield_now().await;
            Ok::<u64, Infallible>(key)
        }
    })
}

/// Drive `service` with `load` and return ns per call.
async fn drive<S>(load: Load, service: S) -> f64
where
    S: Service<u64, Response = u64> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Debug + Send,
{
    async fn call<S>(service: &mut S, key: u64)
    where
        S: Service<u64, Response = u64>,
        S::Error: Debug,
    {
        let ready = service.ready().await.expect("ready");
        let response = ready.call(black_box(key)).await.expect("a response");
        assert_eq!(black_box(response), key);
    }
    match load {
        Load::Alone => {
            let mut service = service;
            alone(ops() * 10, |calls| async move {
                for key in 1..=calls {
                    call(&mut service, key).await;
                }
            })
            .await
        }
        Load::Tasks(count) => {
            tasks(count, |task| {
                let mut service = service.clone();
                async move {
                    for _ in 0..ops() {
                        call(&mut service, task + 1).await;
                    }
                }
            })
            .await
        }
        Load::HotKeys {
            tasks: count,
            keys,
        } => {
            tasks(count, |task| {
                let mut service = service.clone();
                let key = (task % keys) + 1;
                async move {
                    for _ in 0..ops() {
                        call(&mut service, key).await;
                    }
                }
            })
            .await
        }
    }
}

/// A row with no pool: `$stack` is built from `$inner`, the service, on the runtime.
macro_rules! row {
    ($load:expr, | $inner:ident | $stack:expr) => {
        move || {
            runtime().block_on(async {
                let $inner = echo($load);
                drive($load, $stack).await
            })
        }
    };
}

/// A row backed by a gateline pool whose scheduler runs as a task on the runtime. The pool has
/// `$slots` slots and a `$response` response type.
macro_rules! pooled {
    ($load:expr, $slots:expr, $response:ty, | $pool:ident, $inner:ident | $stack:expr) => {
        move || {
            runtime().block_on(async {
                let ($pool, scheduler) = Pool::<(), $response>::builder($slots as u16)
                    .max_requests(4_096)
                    .spawn_tokio();
                let $inner = echo($load);
                let ns = drive($load, $stack).await;
                scheduler.stop();
                scheduler.join().await.expect("stopped");
                ns
            })
        }
    };
}

// tower-resilience's layers, each built as its own docs show, configured never to reject.

fn bulkhead(slots: usize) -> BulkheadLayer {
    BulkheadLayer::builder()
        .max_concurrent_calls(slots)
        .build()
        .expect("a bulkhead")
}

/// The profile every request uses with `Admit`: one slot, interactive priority.
fn admit(_: &u64) -> Profile {
    Profile::interactive()
}

/// The same for `Share`: concurrent requests with the same key share one call.
fn share(key: &u64) -> Submission<()> {
    Submission::from(Profile::read()).with_key(*key)
}

/// A concurrency limit on its own.
fn limit(name: &'static str, about: &'static str, load: Load, slots: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("baseline (bare service)", row!(load, |inner| inner)),
            gateline(
                "gateline: Admit",
                pooled!(load, slots, (), |pool, inner| AdmitLayer::new(pool, admit)
                    .layer(inner)),
            ),
            other(
                "tower: ConcurrencyLimit",
                row!(load, |inner| ConcurrencyLimitLayer::new(slots).layer(inner)),
            ),
            other(
                "tower-resilience: Bulkhead",
                row!(load, |inner| bulkhead(slots).layer(inner)),
            ),
        ],
    })
}

/// A concurrency limit plus single-flight.
fn single_flight(name: &'static str, about: &'static str, load: Load, slots: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("baseline (bare service)", row!(load, |inner| inner)),
            gateline(
                "gateline: Share",
                pooled!(load, slots, u64, |pool, inner| ShareLayer::new(pool, share)
                    .layer(inner)),
            ),
            other(
                "tower-resilience: Bulkhead + Coalesce",
                row!(load, |inner| bulkhead(slots)
                    .layer(CoalesceLayer::new(|key: &u64| *key).layer(inner))),
            ),
        ],
    })
}

/// Single-flight under colliding keys: reports ns/op and calls coalesced per inner service run.
fn single_flight_hot(
    name: &'static str,
    about: &'static str,
    task_count: u64,
    slots: usize,
    keys: u64,
) -> Comparison {
    let load = Load::HotKeys {
        tasks: task_count,
        keys,
    };
    let measured = move |ns: f64, runs: &AtomicU64| Measure {
        ns,
        also: (task_count * ops()) as f64 / runs.load(Ordering::Relaxed).max(1) as f64,
    };
    Comparison::Table(Table {
        name,
        about,
        also: Some("calls/run"),
        rows: vec![
            gateline("gateline: Share", move || {
                runtime().block_on(async {
                    let runs = Arc::new(AtomicU64::new(0));
                    let (pool, scheduler) = Pool::<(), u64>::builder(slots as u16)
                        .max_requests(4_096)
                        .spawn_tokio();
                    let inner = echo_counted(Arc::clone(&runs));
                    let ns = drive(load, ShareLayer::new(pool, share).layer(inner)).await;
                    scheduler.stop();
                    scheduler.join().await.expect("stopped");
                    measured(ns, &runs)
                })
            }),
            other("tower-resilience: Bulkhead + Coalesce", move || {
                runtime().block_on(async {
                    let runs = Arc::new(AtomicU64::new(0));
                    let inner = echo_counted(Arc::clone(&runs));
                    let stack = bulkhead(slots)
                        .layer(CoalesceLayer::new(|key: &u64| *key).layer(inner));
                    let ns = drive(load, stack).await;
                    measured(ns, &runs)
                })
            }),
            // `Coalesce` requires `S::Error: Clone`, which `BulkheadServiceError` does not
            // implement, so `tower-resilience` cannot put `Coalesce` outside `Bulkhead`. Including
            // bare `Coalesce` shows its coalescing cost without a bulkhead in front of it.
            other("tower-resilience: Coalesce (no limit)", move || {
                runtime().block_on(async {
                    let runs = Arc::new(AtomicU64::new(0));
                    let inner = echo_counted(Arc::clone(&runs));
                    let stack = CoalesceLayer::new(|key: &u64| *key).layer(inner);
                    let ns = drive(load, stack).await;
                    measured(ns, &runs)
                })
            }),
        ],
    })
}

/// A tower-resilience stack built up one layer per row vs the same stack with gateline's layer
/// in place of the bulkhead. Each row wraps one more layer around the stack before it, except
/// the last, which puts `Coalesce` innermost.
fn stacks(name: &'static str, about: &'static str, load: Load, slots: usize) -> Comparison {
    let breaker = || {
        CircuitBreakerLayer::builder()
            .failure_rate_threshold(0.5)
            .build()
            .expect("a circuit breaker")
    };
    let timeout = || {
        TimeLimiterLayer::builder()
            .timeout_duration(Duration::from_secs(30))
            .build()
    };
    let rate = || {
        RateLimiterLayer::per_second(1_000_000_000)
            .build()
            .expect("a rate limiter")
    };
    let pair = |name, theirs: Round, ours: Round| Pair { name, theirs, ours };
    Comparison::Stacks(Stacks {
        name,
        about,
        floor: round(row!(load, |inner| inner)),
        columns: ("tower-resilience", "gateline"),
        swap: "gateline column: Admit replaces Bulkhead. On the last row Share replaces Bulkhead \
               + Coalesce.",
        pairs: vec![
            pair(
                "Bulkhead",
                round(row!(load, |inner| bulkhead(slots).layer(inner))),
                round(pooled!(load, slots, (), |pool, inner| AdmitLayer::new(
                    pool, admit
                )
                .layer(inner))),
            ),
            pair(
                "+ CircuitBreaker",
                round(row!(load, |inner| breaker().layer(bulkhead(slots).layer(inner)))),
                round(pooled!(load, slots, (), |pool, inner| breaker()
                    .layer(AdmitLayer::new(pool, admit).layer(inner)))),
            ),
            pair(
                "+ TimeLimiter",
                round(row!(load, |inner| timeout()
                    .layer(breaker().layer(bulkhead(slots).layer(inner))))),
                round(pooled!(load, slots, (), |pool, inner| timeout().layer(
                    breaker().layer(AdmitLayer::new(pool, admit).layer(inner))
                ))),
            ),
            pair(
                "+ RateLimiter",
                round(row!(load, |inner| rate().layer(
                    timeout().layer(breaker().layer(bulkhead(slots).layer(inner)))
                ))),
                round(pooled!(load, slots, (), |pool, inner| rate().layer(
                    timeout().layer(breaker().layer(AdmitLayer::new(pool, admit).layer(inner)))
                ))),
            ),
            pair(
                "+ Coalesce (innermost)",
                round(row!(load, |inner| rate().layer(timeout().layer(
                    breaker().layer(
                        bulkhead(slots).layer(CoalesceLayer::new(|key: &u64| *key).layer(inner))
                    )
                )))),
                round(pooled!(load, slots, u64, |pool, inner| rate().layer(
                    timeout().layer(breaker().layer(ShareLayer::new(pool, share).layer(inner)))
                ))),
            ),
        ],
    })
}

fn main() {
    let one = "1 caller, sequential calls, nothing waits: the pure per-call overhead.";
    let each = "16 tasks on 4 threads, 16 slots. Calls overlap, none wait.";
    let four = "16 tasks on 4 threads, 4 slots. Most calls wait.";
    let hot_one = "16 tasks on 4 threads, 16 slots, 1 hot key. Concurrent calls coalesce.";
    let hot_two = "16 tasks on 4 threads, 4 slots, 2 hot keys. Concurrent calls coalesce.";
    run(
        "gateline's tower layers vs tower's ConcurrencyLimit and tower-resilience",
        vec![
            limit("limit: 1 caller", one, Load::Alone, 16),
            limit("limit: 16 tasks, 16 slots", each, Load::Tasks(16), 16),
            limit("limit: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
            single_flight("single-flight: 1 caller", one, Load::Alone, 16),
            single_flight(
                "single-flight: 16 tasks, 16 slots",
                each,
                Load::Tasks(16),
                16,
            ),
            single_flight("single-flight: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
            single_flight_hot(
                "single-flight (hot key): 16 tasks, 16 slots, 1 key",
                hot_one,
                16,
                16,
                1,
            ),
            single_flight_hot(
                "single-flight (hot keys): 16 tasks, 4 slots, 2 keys",
                hot_two,
                16,
                4,
                2,
            ),
            stacks("stacks: 1 caller", one, Load::Alone, 16),
            stacks("stacks: 16 tasks, 16 slots", each, Load::Tasks(16), 16),
            stacks("stacks: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
        ],
    );
}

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
//!   `Coalesce`, gateline's `Share`. Every caller here uses its own key, so nothing is shared
//!   and every call runs: the table measures the overhead of the machinery.
//! - **stacks**: a tower-resilience stack built up one layer at a time vs the same stack with
//!   gateline's layer in place of the bulkhead (or of the bulkhead and the coalescing).
//!
//! Each runs three ways: 1 caller, which is the pure per-call overhead when nothing waits,
//! then 16 tasks on 16 slots (uncontended) and 16 tasks on 4 slots (contended).

use std::{
    convert::Infallible,
    fmt::Debug,
    hint::black_box,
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
    /// N concurrent tasks, each calling in a loop. The service yields once per call, like work
    /// that awaits I/O, so calls overlap.
    Tasks(u64),
}

/// The service every row wraps: it echoes the key it was called with.
fn echo(
    load: Load,
) -> impl Service<u64, Response = u64, Error = Infallible, Future: Send + 'static> + Clone + Send + 'static
{
    let yields = matches!(load, Load::Tasks(_));
    service_fn(move |key: u64| async move {
        if yields {
            yield_now().await;
        }
        Ok::<u64, Infallible>(key)
    })
}

/// Drive `service` with `load` and return ns per call. Every caller uses keys no other caller
/// uses.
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
            stacks("stacks: 1 caller", one, Load::Alone, 16),
            stacks("stacks: 16 tasks, 16 slots", each, Load::Tasks(16), 16),
            stacks("stacks: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
        ],
    );
}

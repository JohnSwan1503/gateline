//! gateline's tower layers beside tower's own concurrency limit and the layers of
//! `tower-resilience`.
//!
//! ```sh
//! cargo bench -p gateline-compare --bench tower_resilience
//! cargo bench -p gateline-compare --bench tower_resilience -- "one caller"
//! cargo bench -p gateline-compare --bench tower_resilience -- --list
//! ```
//!
//! Every row wraps the same service, which hands back the number it was asked for, and every
//! row is called the same way: `service.ready().await?.call(key).await`.
//!
//! - **a limit**: at most so many calls at once. tower's `ConcurrencyLimit`, tower-resilience's
//!   `Bulkhead`, gateline's `Admit`.
//! - **a limit and single-flight**: calls for the same key at the same moment share one call
//!   of the service. tower-resilience's `Bulkhead` around its `Coalesce`, gateline's `Share`.
//!   Every caller here has a key of its own, so nothing is shared and every call runs: the
//!   table is what the machinery costs.
//! - **stacks**: tower-resilience's layers added one at a time, and the same stack with
//!   gateline's layer in place of the bulkhead, or of the bulkhead and the coalescing.
//!
//! Each is run by one caller, which is what a layer adds to a call that never waits, and by
//! sixteen tasks at once, with a slot for each and with four slots between them.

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

/// Who calls the service.
#[derive(Clone, Copy)]
enum Load {
    /// One caller, one call after another: nothing ever waits.
    Alone,
    /// So many tasks at once, each calling in a loop. The service yields once in each call, as
    /// work that awaits something does, so calls overlap.
    Tasks(u64),
}

/// The service every row wraps: it hands back the key it was asked for.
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

/// Call `service` as `load` says, and return nanoseconds for one call. Every caller asks for
/// keys nobody else asks for.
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

/// A row with no pool behind it: `$stack` is built from `$inner`, the service, on the runtime.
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

/// A row with a gateline pool behind it, whose scheduler is a task on the runtime. The pool
/// has `$slots` slots and responds with a `$response`.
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

// tower-resilience's layers, each as its own documentation builds it, set never to refuse.

fn bulkhead(slots: usize) -> BulkheadLayer {
    BulkheadLayer::builder()
        .max_concurrent_calls(slots)
        .build()
        .expect("a bulkhead")
}

/// What a request of the layers asks of a pool: a slot, as interactive work.
fn admit(_: &u64) -> Profile {
    Profile::interactive()
}

/// The same, sharing the call with whoever asks for the same key at the same moment.
fn share(key: &u64) -> Submission<()> {
    Submission::from(Profile::read()).with_key(*key)
}

/// A limit alone.
fn limit(name: &'static str, about: &'static str, load: Load, slots: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("the service alone", row!(load, |inner| inner)),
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

/// A limit, and calls for one key shared.
fn single_flight(name: &'static str, about: &'static str, load: Load, slots: usize) -> Comparison {
    Comparison::Table(Table {
        name,
        about,
        also: None,
        rows: vec![
            floor("the service alone", row!(load, |inner| inner)),
            gateline(
                "gateline: Share",
                pooled!(load, slots, u64, |pool, inner| ShareLayer::new(pool, share)
                    .layer(inner)),
            ),
            other(
                "tower-resilience: Bulkhead, Coalesce",
                row!(load, |inner| bulkhead(slots)
                    .layer(CoalesceLayer::new(|key: &u64| *key).layer(inner))),
            ),
        ],
    })
}

/// tower-resilience's layers added one at a time, outermost first as they are named, and the
/// same stack with gateline's layer in the bulkhead's place.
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
        columns: (
            "tower-resilience throughout",
            "gateline in the limit's place",
        ),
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
                "CircuitBreaker, Bulkhead",
                round(row!(load, |inner| breaker().layer(bulkhead(slots).layer(inner)))),
                round(pooled!(load, slots, (), |pool, inner| breaker()
                    .layer(AdmitLayer::new(pool, admit).layer(inner)))),
            ),
            pair(
                "TimeLimiter, CircuitBreaker, Bulkhead",
                round(row!(load, |inner| timeout()
                    .layer(breaker().layer(bulkhead(slots).layer(inner))))),
                round(pooled!(load, slots, (), |pool, inner| timeout().layer(
                    breaker().layer(AdmitLayer::new(pool, admit).layer(inner))
                ))),
            ),
            pair(
                "RateLimiter, TimeLimiter, CircuitBreaker, Bulkhead",
                round(row!(load, |inner| rate().layer(
                    timeout().layer(breaker().layer(bulkhead(slots).layer(inner)))
                ))),
                round(pooled!(load, slots, (), |pool, inner| rate().layer(
                    timeout().layer(breaker().layer(AdmitLayer::new(pool, admit).layer(inner)))
                ))),
            ),
            pair(
                "the same, and Coalesce innermost",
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
    let one = "One caller, one call after another, so nothing waits: what a layer adds to a call.";
    let each = "16 tasks at once on 4 threads and a slot for each: calls overlap and none waits.";
    let four =
        "16 tasks at once on 4 threads and 4 slots between them: most calls wait their turn.";
    run(
        "gateline's tower layers, tower's ConcurrencyLimit and tower-resilience's layers",
        vec![
            limit("a limit: one caller", one, Load::Alone, 16),
            limit("a limit: 16 tasks, 16 slots", each, Load::Tasks(16), 16),
            limit("a limit: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
            single_flight("single-flight: one caller", one, Load::Alone, 16),
            single_flight(
                "single-flight: 16 tasks, 16 slots",
                each,
                Load::Tasks(16),
                16,
            ),
            single_flight("single-flight: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
            stacks("stacks: one caller", one, Load::Alone, 16),
            stacks("stacks: 16 tasks, 16 slots", each, Load::Tasks(16), 16),
            stacks("stacks: 16 tasks, 4 slots", four, Load::Tasks(16), 4),
        ],
    );
}

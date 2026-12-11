//! What telling the pool about priority buys a service under overload.
//!
//! A service that can do four things at once is asked for far more: forty-eight background
//! reports that come back as fast as they are served, eight users loading pages, and a
//! health check every ten milliseconds. The same load is run three times through
//! `gateline::tower::AdmitLayer`, with one thing changed each time:
//!
//! 1. every request is described alike, so they are served in the order they came, as a
//!    plain concurrency limit would serve them;
//! 2. each request says how urgent it is;
//! 3. the same, and the pool is told to shed load: whatever is less urgent than a user's
//!    page is turned away as it arrives, and told so at once, where it would have waited.
//!
//! The layer goes on any tower service the same way, an axum `Router` among them.
//!
//! ```sh
//! cargo run --release --example overload --features tokio,tower
//! ```
//!
//! Built with the `metrics` feature as well, the pool says after each run what it counted.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    time::{
        Duration,
        Instant,
    },
};

#[cfg(feature = "metrics")]
use gateline::PoolMetrics;
use gateline::{
    Pool,
    profile::{
        Priority,
        Profile,
    },
    tower::{
        AdmitLayer,
        Error,
    },
};
use tower::{
    ServiceBuilder,
    ServiceExt,
};

#[derive(Debug, Clone, Copy)]
enum Request {
    Health,
    Page,
    Report,
}

/// Every request alike: first come, first served.
fn alike(_: &Request) -> Profile {
    Profile::interactive()
}

/// Each request by what it is.
fn by_priority(request: &Request) -> Profile {
    match request {
        // Must never wait behind users, or a busy service looks like a dead one.
        Request::Health => Profile::critical(),
        // Someone is waiting.
        Request::Page => Profile::interactive(),
        // Nobody is waiting, but it has to run eventually.
        Request::Report => Profile::background(),
    }
}

/// How long each run lasts.
const RUN: Duration = Duration::from_millis(600);

/// What one run measured: how long each health check and each page took, the wait
/// included, how many reports were served and how many turned away, and what the pool
/// counted of it all, in a build that counts.
struct Measured {
    health: Vec<Duration>,
    pages: Vec<Duration>,
    reports: usize,
    turned_away: usize,
    #[cfg(feature = "metrics")]
    metrics: PoolMetrics,
}

async fn run(classify: fn(&Request) -> Profile, shed: bool) -> Measured {
    let (pool, scheduler) = Pool::slots(4).max_requests(1_000).spawn_tokio();
    if shed {
        // Nothing less urgent than a page from here on: it is rejected, not held.
        pool.shed_below(Priority::Interactive);
    }

    // The service: two milliseconds of work for whatever it is asked.
    let service = ServiceBuilder::new()
        .layer(AdmitLayer::new(pool.clone(), classify))
        .service_fn(|_: Request| async {
            tokio::time::sleep(Duration::from_millis(2)).await;
            Ok::<_, Infallible>(())
        });

    let until = Instant::now() + RUN;
    let turned_away = Arc::new(AtomicUsize::new(0));
    // One caller: ask, wait for the response, rest, ask again. Returns how long each took.
    let caller = |request: Request, rest: Duration, served: Option<Arc<AtomicUsize>>| {
        let (service, turned_away) = (service.clone(), turned_away.clone());
        tokio::spawn(async move {
            let mut took = Vec::new();
            while Instant::now() < until {
                let asked = Instant::now();
                match service.clone().oneshot(request).await {
                    Ok(()) => {
                        took.push(asked.elapsed());
                        if let Some(served) = &served {
                            served.fetch_add(1, Ordering::Relaxed);
                        }
                        tokio::time::sleep(rest).await;
                    }
                    // Shed: told at once, with nothing held for it. A caller that is
                    // turned away comes back later, not straight away.
                    Err(Error::Rejected) => {
                        turned_away.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(other) => panic!("{other:?}"),
                }
            }
            took
        })
    };

    let reports = Arc::new(AtomicUsize::new(0));
    let reporters: Vec<_> = (0..48)
        .map(|_| caller(Request::Report, Duration::ZERO, Some(reports.clone())))
        .collect();
    let users: Vec<_> = (0..8)
        .map(|_| caller(Request::Page, Duration::from_millis(10), None))
        .collect();
    let health = caller(Request::Health, Duration::from_millis(10), None);

    let health = health.await.unwrap();
    let mut pages = Vec::new();
    for user in users {
        pages.extend(user.await.unwrap());
    }
    for reporter in reporters {
        reporter.await.unwrap();
    }
    // What the pool counted, once everyone has their answer.
    #[cfg(feature = "metrics")]
    let metrics = pool.metrics();

    scheduler.stop();
    scheduler.join().await.unwrap();
    Measured {
        health,
        pages,
        reports: reports.load(Ordering::Relaxed),
        turned_away: turned_away.load(Ordering::Relaxed),
        #[cfg(feature = "metrics")]
        metrics,
    }
}

/// The time 99 in 100 were served within.
fn p99(took: &mut [Duration]) -> Duration {
    took.sort();
    took[(took.len() * 99).div_ceil(100).saturating_sub(1)]
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut alike = run(alike, false).await;
        let mut urgent = run(by_priority, false).await;
        let mut shed = run(by_priority, true).await;

        println!(
            "                         health p99    page p99    pages    reports    turned away"
        );
        for (name, measured) in [
            ("all alike", &mut alike),
            ("by priority", &mut urgent),
            ("by priority, shedding", &mut shed),
        ] {
            println!(
                "{name:<24} {:>10.1?} {:>11.1?} {:>8} {:>10} {:>14}",
                p99(&mut measured.health),
                p99(&mut measured.pages),
                measured.pages.len(),
                measured.reports,
                measured.turned_away,
            );
        }
        #[cfg(feature = "metrics")]
        {
            println!();
            println!("what the pool counted         rejected    full    reports sent ahead");
            for (name, measured) in [
                ("all alike", &alike),
                ("by priority", &urgent),
                ("by priority, shedding", &shed),
            ] {
                let metrics = &measured.metrics;
                println!(
                    "{name:<24} {:>13} {:>7} {:>21}",
                    metrics.rejected, metrics.full, metrics.starvation_promotions,
                );
                // Nothing is left behind: no request waits, and every slot is back.
                assert_eq!(metrics.total_waiting(), 0);
                assert_eq!(metrics.status.busy(), 0);
            }
            // The pool counted every report it turned away, and turned none away before.
            assert_eq!(shed.metrics.rejected, shed.turned_away as u64);
            assert_eq!((alike.metrics.rejected, urgent.metrics.rejected), (0, 0));
        }

        // Described alike, a health check waits behind every report in line. By priority it
        // waits for a slot to come free and no longer.
        assert!(p99(&mut urgent.health) * 2 < p99(&mut alike.health));
        assert!(p99(&mut urgent.pages) * 2 < p99(&mut alike.pages));
        // So users, who ask again once they have their response, are served more pages
        // in the same time. Reports give way and are still served: fewer of them, since
        // by default a quarter of the slots is kept from background work, for whoever
        // is waiting. `Builder::slot_limit` moves that.
        assert!(urgent.pages.len() > alike.pages.len());
        assert!(urgent.reports > 0);
        // Shedding turns them away: none is served, and each is told at once, so none
        // waits in the pool for a turn that is not coming.
        assert_eq!(shed.reports, 0);
        assert!(shed.turned_away > 0);
        // And users are served no worse for it than when reports waited behind them.
        assert!(p99(&mut shed.pages) * 2 < p99(&mut alike.pages));
    });
}

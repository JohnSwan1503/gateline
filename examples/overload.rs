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
//! 3. the same, and the pool is told to shed load: nothing below interactive is let in.
//!
//! The layer goes on any tower service the same way, an axum `Router` among them.
//!
//! ```sh
//! cargo run --release --example overload --features tokio,tower
//! ```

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

use gateline::{
    Pool,
    profile::{
        Priority,
        Profile,
    },
    tower::AdmitLayer,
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
    Profile::read()
}

/// Each request by what it is.
fn by_priority(request: &Request) -> Profile {
    match request {
        // Must never wait behind users, or a busy service looks like a dead one.
        Request::Health => Profile::read().with_priority(Priority::Critical),
        // Someone is waiting.
        Request::Page => Profile::read(),
        // Nobody is waiting, but it has to run eventually.
        Request::Report => Profile::read().with_priority(Priority::Background),
    }
}

/// How long each run lasts.
const RUN: Duration = Duration::from_millis(600);

/// What one run measured: how long each health check and each page took, the wait
/// included, and how many reports were served.
struct Measured {
    health: Vec<Duration>,
    pages: Vec<Duration>,
    reports: usize,
}

async fn run(classify: fn(&Request) -> Profile, shed: bool) -> Measured {
    let (pool, scheduler) = Pool::<(), ()>::builder(4).max_requests(1_000).spawn_tokio();
    if shed {
        pool.raise_floor(Priority::Interactive);
    }

    // The service: two milliseconds of work for whatever it is asked.
    let service = ServiceBuilder::new()
        .layer(AdmitLayer::new(pool.clone(), classify))
        .service_fn(|_: Request| async {
            tokio::time::sleep(Duration::from_millis(2)).await;
            Ok::<_, Infallible>(())
        });

    let until = Instant::now() + RUN;
    // One caller: ask, wait for the response, rest, ask again. Returns how long each took.
    let caller = |request: Request, rest: Duration, served: Option<Arc<AtomicUsize>>| {
        let service = service.clone();
        tokio::spawn(async move {
            let mut took = Vec::new();
            while Instant::now() < until {
                let asked = Instant::now();
                if service.clone().oneshot(request).await.is_ok() {
                    took.push(asked.elapsed());
                    if let Some(served) = &served {
                        served.fetch_add(1, Ordering::Relaxed);
                    }
                }
                tokio::time::sleep(rest).await;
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
    // The reports served during the run. With the floor raised they are still waiting:
    // lower it, and they are served.
    let served = reports.load(Ordering::Relaxed);
    pool.lower_floor(Priority::BestEffort);
    for reporter in reporters {
        reporter.await.unwrap();
    }

    scheduler.stop();
    scheduler.join().await.unwrap();
    Measured {
        health,
        pages,
        reports: served,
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

        println!("                         health p99    page p99    pages    reports");
        for (name, measured) in [
            ("all alike", &mut alike),
            ("by priority", &mut urgent),
            ("by priority, shedding", &mut shed),
        ] {
            println!(
                "{name:<24} {:>10.1?} {:>11.1?} {:>8} {:>10}",
                p99(&mut measured.health),
                p99(&mut measured.pages),
                measured.pages.len(),
                measured.reports,
            );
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
        // Shedding stops them until the floor comes down.
        assert_eq!(shed.reports, 0);
    });
}

//! The tower layer on a multi-thread tokio runtime, under both tokio drivers: never more
//! requests under way than the pool has slots, and everything given back when responses are
//! dropped wherever they happen to be.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    time::Duration,
};

use gateline::{
    Policy,
    Pool,
    Scheduler,
    driver,
    profile::{
        Profile,
        Urgency,
    },
    tower::{
        AdmitLayer,
        Error,
    },
};
use tokio::{
    runtime::Runtime,
    task::yield_now,
};
use tower::{
    Service,
    ServiceBuilder,
    ServiceExt,
};

const SLOTS: u16 = 3;
const REQUESTS: u16 = 64;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_time()
        .build()
        .expect("a runtime")
}

fn drive(
    combining: bool,
    pool: Pool<(), ()>,
    scheduler: Scheduler<(), ()>,
) -> driver::tokio::Handle {
    let dispatch = |_| unreachable!("a layer leases: nothing is dispatched");
    if combining {
        driver::tokio::spawn_combining(pool, scheduler, dispatch)
    } else {
        driver::tokio::spawn(pool, scheduler, dispatch)
    }
}

/// How many requests are under way, and the most there have been at once.
#[derive(Default)]
struct Flying {
    now: AtomicUsize,
    most: AtomicUsize,
}

/// One request under way, until it is dropped: by its response, or with it, part way.
struct Under(Arc<Flying>);

impl Under {
    fn way(flying: &Arc<Flying>) -> Under {
        let now = flying.now.fetch_add(1, Ordering::SeqCst) + 1;
        flying.most.fetch_max(now, Ordering::SeqCst);
        Under(Arc::clone(flying))
    }
}

impl Drop for Under {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A service behind `pool` that yields `yields` times under its slot and answers a request
/// with the next number. Every third request is critical and every seventh weighs two.
fn service(
    pool: &Pool<(), ()>,
    flying: &Arc<Flying>,
    yields: usize,
) -> impl Service<u32, Response = u32, Error = Error<Infallible>, Future: Send> + Clone + Send + 'static
{
    let flying = Arc::clone(flying);
    let admit = AdmitLayer::new(pool.clone(), |request: &u32| {
        let profile = match request % 3 {
            0 => Profile::write().with_urgency(Urgency::Critical),
            _ => Profile::write(),
        };
        (profile, if request.is_multiple_of(7) { 2 } else { 1 })
    });
    ServiceBuilder::new()
        .layer(admit)
        .service_fn(move |request: u32| {
            let flying = Arc::clone(&flying);
            async move {
                let _under = Under::way(&flying);
                for _ in 0..yields {
                    yield_now().await;
                }
                Ok::<u32, Infallible>(request + 1)
            }
        })
}

/// Nothing is held of the pool: no slot, no weight, and no place in its table of requests.
async fn assert_drained(pool: &Pool<(), ()>) {
    // A slot given back rings the scheduler, which retires what was granted on its next pass.
    for _ in 0..1_000 {
        if pool.ledger().busy() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let ledger = pool.ledger();
    assert_eq!((ledger.busy(), ledger.weight()), (0, 0), "{ledger:?}");
    // With every slot held, each request in the table can wait: none of them leaked.
    let mut waiting = None;
    for _ in 0..1_000 {
        let held: Vec<_> = (0..SLOTS)
            .map(|_| pool.lease(Profile::write()).expect("no index needed"))
            .collect();
        let asked: Vec<_> = (0..REQUESTS)
            .map(|_| pool.lease(Profile::write()))
            .collect();
        let room = asked.iter().filter(|leasing| leasing.is_ok()).count();
        drop(asked);
        drop(held);
        waiting = Some(room);
        if room == usize::from(REQUESTS) {
            break;
        }
        // A request given up is released a pass after the scheduler comes to it.
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        waiting,
        Some(usize::from(REQUESTS)),
        "a place in the table leaked"
    );
}

fn never_more_than_the_slots(combining: bool) {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(SLOTS, REQUESTS, Policy::for_slots(SLOTS));
        let handle = drive(combining, pool.clone(), scheduler);
        let flying = Arc::new(Flying::default());
        let service = service(&pool, &flying, 1);
        let tasks: Vec<_> = (0..16u32)
            .map(|task| {
                let mut service = service.clone();
                tokio::spawn(async move {
                    for n in 0..2_000 {
                        let request = task * 10_000 + n;
                        let ready = service.ready().await.expect("ready");
                        assert_eq!(ready.call(request).await, Ok(request + 1));
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let most = flying.most.load(Ordering::SeqCst);
        assert!((1..=usize::from(SLOTS)).contains(&most), "{most} at once");
        assert_drained(&pool).await;
        handle.stop();
        handle.join().await.expect("stopped");
    });
}

#[test]
fn never_more_requests_under_way_than_slots() {
    never_more_than_the_slots(false);
}

#[test]
fn never_more_requests_under_way_than_slots_combining() {
    never_more_than_the_slots(true);
}

fn aborted_gives_back(combining: bool) {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(SLOTS, REQUESTS, Policy::for_slots(SLOTS));
        let handle = drive(combining, pool.clone(), scheduler);
        let flying = Arc::new(Flying::default());
        let service = service(&pool, &flying, 3);
        for round in 0..20u32 {
            let tasks: Vec<_> = (0..24u32)
                .map(|task| {
                    let mut service = service.clone();
                    tokio::spawn(async move {
                        for n in 0.. {
                            let request = task * 10_000 + n;
                            let ready = service.ready().await.expect("ready");
                            match ready.call(request).await {
                                Ok(answer) => assert_eq!(answer, request + 1),
                                Err(Error::Full) => yield_now().await,
                                Err(other) => panic!("{other:?}"),
                            }
                        }
                    })
                })
                .collect();
            // Long enough for some to wait and some to run, then gone, wherever each is.
            tokio::time::sleep(Duration::from_micros(200 + 150 * u64::from(round))).await;
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                assert!(task.await.expect_err("aborted").is_cancelled());
            }
        }
        let most = flying.most.load(Ordering::SeqCst);
        assert!((1..=usize::from(SLOTS)).contains(&most), "{most} at once");
        assert_eq!(flying.now.load(Ordering::SeqCst), 0);
        assert_drained(&pool).await;
        handle.stop();
        handle.join().await.expect("stopped");
    });
}

#[test]
fn aborted_requests_give_everything_back() {
    aborted_gives_back(false);
}

#[test]
fn aborted_requests_give_everything_back_combining() {
    aborted_gives_back(true);
}

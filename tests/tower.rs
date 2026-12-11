//! The tower layers on a multi-thread tokio runtime, under both tokio drivers: never more
//! requests under way than the pool has slots, everything given back when responses are dropped
//! wherever they happen to be, and under `Share` every request responded to for its own key, by
//! fewer calls than there were requests.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    time::Duration,
};

use gateline::{
    Policy,
    Pool,
    Scheduler,
    Submission,
    driver,
    profile::{
        Priority,
        Profile,
    },
    tower::{
        AdmitLayer,
        Error,
        ShareLayer,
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

fn drive<Res: Send + Sync + 'static>(
    combining: bool,
    pool: Pool<(), Res>,
    scheduler: Scheduler<(), Res>,
) -> driver::tokio::Handle {
    let dispatch = |_| unreachable!("a layer runs its own work: nothing is dispatched");
    if combining {
        driver::tokio::spawn_combining(pool, scheduler, dispatch)
    } else {
        driver::tokio::spawn(pool, scheduler, dispatch)
    }
}

/// How many requests are under way, and the most there have been at once.
#[derive(Default)]
struct InFlight {
    now: AtomicUsize,
    most: AtomicUsize,
}

/// One request under way, until it is dropped: by its response, or with it, part way.
struct Under(Arc<InFlight>);

impl Under {
    fn way(in_flight: &Arc<InFlight>) -> Under {
        let now = in_flight.now.fetch_add(1, Ordering::SeqCst) + 1;
        in_flight.most.fetch_max(now, Ordering::SeqCst);
        Under(Arc::clone(in_flight))
    }
}

impl Drop for Under {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A service behind `pool` that yields `yields` times under its slot and responds to a request
/// with the next number. Every third request is critical and every seventh weighs two.
fn service(
    pool: &Pool<(), ()>,
    in_flight: &Arc<InFlight>,
    yields: usize,
) -> impl Service<u32, Response = u32, Error = Error<Infallible>, Future: Send> + Clone + Send + 'static
{
    let in_flight = Arc::clone(in_flight);
    let admit = AdmitLayer::new(pool.clone(), |request: &u32| {
        let profile = match request % 3 {
            0 => Profile::write().with_priority(Priority::Critical),
            _ => Profile::write(),
        };
        (profile, if request.is_multiple_of(7) { 2 } else { 1 })
    });
    ServiceBuilder::new()
        .layer(admit)
        .service_fn(move |request: u32| {
            let in_flight = Arc::clone(&in_flight);
            async move {
                let _under = Under::way(&in_flight);
                for _ in 0..yields {
                    yield_now().await;
                }
                Ok::<u32, Infallible>(request + 1)
            }
        })
}

/// Call `service` until the pool has room for the request. A place in the pool's table is a
/// request's until the scheduler has retired it, a tick after it is done, so a table can be
/// full for a moment of requests that are over: sixteen tasks filled sixty-four places that
/// way, on a machine with more threads running than cores, in five runs of 120.
async fn call<S>(service: &mut S, request: u32) -> u32
where
    S: Service<u32, Response = u32, Error = Error<Infallible>>,
{
    loop {
        let ready = service.ready().await.expect("ready");
        match ready.call(request).await {
            Ok(response) => return response,
            Err(Error::Full) => yield_now().await,
            Err(other) => panic!("{other:?}"),
        }
    }
}

/// Nothing is held of the pool: no slot, no weight, and no place in its table of requests.
///
/// Looked for, not read once. A slot given back notifies the scheduler, which retires what it
/// granted on its next tick; a request given up is released a tick after the scheduler comes
/// to it, and one it had granted just as its caller went takes a slot for a moment and gives
/// it back. So the pool is drained once it is seen with nothing busy and, with every slot
/// held, a place in the table for every request it has room for. Asked for as critical work,
/// which may use all of the room: anything less urgent is kept out of a part of it.
async fn assert_drained<Res>(pool: &Pool<(), Res>) {
    for _ in 0..2_000 {
        let status = pool.status();
        if (status.busy(), status.weight()) == (0, 0) {
            let held: Vec<_> = (0..SLOTS).map(|_| pool.acquire(Profile::write())).collect();
            let mut asked: Vec<_> = (0..REQUESTS)
                .map(|_| pool.acquire(Profile::critical()))
                .collect();
            // An acquire the pool had no room for says so the first time it is polled.
            let cx = &mut Context::from_waker(Waker::noop());
            let whole = asked.iter_mut().all(|acquire| {
                !matches!(acquire.poll(cx), Poll::Ready(Err(gateline::Error::Full)))
            });
            drop(asked);
            drop(held);
            if whole {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("something is still held: {:?}", pool.status());
}

fn never_more_than_the_slots(combining: bool) {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), ()>::new(SLOTS, REQUESTS, Policy::for_slots(SLOTS));
        let handle = drive(combining, pool.clone(), scheduler);
        let in_flight = Arc::new(InFlight::default());
        let service = service(&pool, &in_flight, 1);
        let tasks: Vec<_> = (0..16u32)
            .map(|task| {
                let mut service = service.clone();
                tokio::spawn(async move {
                    for n in 0..2_000 {
                        let request = task * 10_000 + n;
                        assert_eq!(call(&mut service, request).await, request + 1);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let most = in_flight.most.load(Ordering::SeqCst);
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
        let in_flight = Arc::new(InFlight::default());
        let service = service(&pool, &in_flight, 3);
        for round in 0..20u32 {
            let tasks: Vec<_> = (0..24u32)
                .map(|task| {
                    let mut service = service.clone();
                    tokio::spawn(async move {
                        for n in 0.. {
                            let request = task * 10_000 + n;
                            let ready = service.ready().await.expect("ready");
                            match ready.call(request).await {
                                Ok(response) => assert_eq!(response, request + 1),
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
        let most = in_flight.most.load(Ordering::SeqCst);
        assert!((1..=usize::from(SLOTS)).contains(&most), "{most} at once");
        assert_eq!(in_flight.now.load(Ordering::SeqCst), 0);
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

/// How many keys the requests are spread over: a request's key is what it leaves over eight.
const KEYS: u32 = 8;

/// A service behind `pool` that shares by key: it yields `yields` times under its slot and
/// responds to a request with its key, so whoever leads a group responds for everyone in it.
fn sharing(
    pool: &Pool<(), u32>,
    in_flight: &Arc<InFlight>,
    calls: &Arc<AtomicUsize>,
    yields: usize,
) -> impl Service<u32, Response = u32, Error = Error<Infallible>, Future: Send> + Clone + Send + 'static
{
    let (in_flight, calls) = (Arc::clone(in_flight), Arc::clone(calls));
    let share = ShareLayer::new(pool.clone(), |request: &u32| {
        Submission::from(Profile::read()).with_key(u64::from(request % KEYS) + 1)
    });
    ServiceBuilder::new()
        .layer(share)
        .service_fn(move |request: u32| {
            let in_flight = Arc::clone(&in_flight);
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                let _under = Under::way(&in_flight);
                for _ in 0..yields {
                    yield_now().await;
                }
                Ok::<u32, Infallible>(request % KEYS)
            }
        })
}

fn shared_calls_respond_to_everyone(combining: bool) {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), u32>::new(SLOTS, REQUESTS, Policy::for_slots(SLOTS));
        let handle = drive(combining, pool.clone(), scheduler);
        let (in_flight, calls) = (Arc::new(InFlight::default()), Arc::new(AtomicUsize::new(0)));
        let service = sharing(&pool, &in_flight, &calls, 2);
        const EACH: u32 = 2_000;
        let tasks: Vec<_> = (0..16u32)
            .map(|task| {
                let mut service = service.clone();
                tokio::spawn(async move {
                    for n in 0..EACH {
                        let request = task + n;
                        assert_eq!(call(&mut service, request).await, request % KEYS);
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("ran");
        }
        let most = in_flight.most.load(Ordering::SeqCst);
        assert!((1..=usize::from(SLOTS)).contains(&most), "{most} at once");
        // Sixteen tasks over eight keys, each call across two yields: some were shared.
        let calls = calls.load(Ordering::SeqCst);
        assert!(
            (1..(16 * EACH) as usize).contains(&calls),
            "{calls} calls for {} requests",
            16 * EACH
        );
        assert_drained(&pool).await;
        handle.stop();
        handle.join().await.expect("stopped");
    });
}

#[test]
fn shared_calls_respond_to_every_request_for_its_key() {
    shared_calls_respond_to_everyone(false);
}

#[test]
fn shared_calls_respond_to_every_request_for_its_key_combining() {
    shared_calls_respond_to_everyone(true);
}

fn aborted_sharing_gives_back(combining: bool) {
    runtime().block_on(async {
        let (pool, scheduler) = Pool::<(), u32>::new(SLOTS, REQUESTS, Policy::for_slots(SLOTS));
        let handle = drive(combining, pool.clone(), scheduler);
        let (in_flight, calls) = (Arc::new(InFlight::default()), Arc::new(AtomicUsize::new(0)));
        let service = sharing(&pool, &in_flight, &calls, 3);
        for round in 0..20u32 {
            let tasks: Vec<_> = (0..24u32)
                .map(|task| {
                    let mut service = service.clone();
                    tokio::spawn(async move {
                        for n in 0.. {
                            let request = task + n;
                            let ready = service.ready().await.expect("ready");
                            match ready.call(request).await {
                                Ok(response) => assert_eq!(response, request % KEYS),
                                Err(Error::Full) => yield_now().await,
                                Err(other) => panic!("{other:?}"),
                            }
                        }
                    })
                })
                .collect();
            // Long enough for some to lead, some to follow and some to wait, then gone: leaders
            // that have followers among them, whose groups the rest must lead or leave.
            tokio::time::sleep(Duration::from_micros(200 + 150 * u64::from(round))).await;
            for task in &tasks {
                task.abort();
            }
            for task in tasks {
                assert!(task.await.expect_err("aborted").is_cancelled());
            }
        }
        let most = in_flight.most.load(Ordering::SeqCst);
        assert!((1..=usize::from(SLOTS)).contains(&most), "{most} at once");
        assert_eq!(in_flight.now.load(Ordering::SeqCst), 0);
        assert_drained(&pool).await;
        handle.stop();
        handle.join().await.expect("stopped");
    });
}

#[test]
fn aborted_shared_requests_give_everything_back() {
    aborted_sharing_gives_back(false);
}

#[test]
fn aborted_shared_requests_give_everything_back_combining() {
    aborted_sharing_gives_back(true);
}

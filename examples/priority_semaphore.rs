//! A semaphore that knows what matters.
//!
//! One slot, and six callers that want it at once. A plain semaphore would serve them in the
//! order they came. This one serves the health check first, then the people waiting on an
//! answer, then the background jobs, and tells the nice-to-have work to go away, since there
//! is no room for it.
//!
//! ```sh
//! cargo run --example priority_semaphore --features tokio
//! ```

use std::sync::{
    Arc,
    Mutex,
};

use gateline::{
    Pool,
    profile::{
        Profile,
        Urgency,
    },
};
use tokio::sync::Barrier;

/// One piece of work: take a place in line at `urgency`, wait for the slot, note that it ran.
async fn work(pool: Pool, urgency: Urgency, in_line: Arc<Barrier>, ran: Arc<Mutex<Vec<Urgency>>>) {
    // Asking takes the place in line. Awaiting waits for the turn.
    let asking = pool
        .lease(Profile::write().with_urgency(urgency))
        .expect("room to wait");
    in_line.wait().await;
    let lease = asking.await.expect("not turned away");
    ran.lock().unwrap().push(urgency);
    // The slot goes back when the lease is dropped.
    drop(lease);
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        // One slot. The scheduler is a task on this runtime.
        let (pool, scheduler) = Pool::builder(1).spawn_tokio();

        // Take the slot, so that everyone after has to wait.
        let held = pool
            .lease(Profile::write())
            .unwrap()
            .await
            .expect("the pool is empty");

        // Nice-to-have work does not wait for a busy pool: it is turned away at once. This
        // is `try_acquire`.
        let prefetch = Profile::read().with_urgency(Urgency::Opportunistic);
        assert!(pool.lease(prefetch).unwrap().await.is_none());

        // Five callers get in line, the least urgent first.
        let arrivals = [
            Urgency::Deferred,
            Urgency::Deferred,
            Urgency::Interactive,
            Urgency::Interactive,
            Urgency::Critical,
        ];
        let in_line = Arc::new(Barrier::new(arrivals.len() + 1));
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut callers = Vec::new();
        for urgency in arrivals {
            callers.push(tokio::spawn(work(
                pool.clone(),
                urgency,
                in_line.clone(),
                ran.clone(),
            )));
        }

        // Once all five are in line, give the slot back.
        in_line.wait().await;
        drop(held);
        for caller in callers {
            caller.await.unwrap();
        }

        // They ran in order of urgency, not of arrival.
        let ran = ran.lock().unwrap().clone();
        println!("arrived: {arrivals:?}");
        println!("ran:     {ran:?}");
        assert_eq!(
            ran,
            [
                Urgency::Critical,
                Urgency::Interactive,
                Urgency::Interactive,
                Urgency::Deferred,
                Urgency::Deferred,
            ]
        );

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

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
    Error,
    Pool,
    profile::{
        Priority,
        Profile,
    },
};
use tokio::sync::Barrier;

/// One piece of work: take a place in line at `priority`, wait for the slot, note that it ran.
async fn work(
    pool: Pool,
    priority: Priority,
    in_line: Arc<Barrier>,
    ran: Arc<Mutex<Vec<Priority>>>,
) {
    // Asking takes the place in line. Awaiting waits for the turn.
    let asking = pool.acquire(Profile::write().with_priority(priority));
    in_line.wait().await;
    let permit = asking.await.expect("not turned away");
    ran.lock().unwrap().push(priority);
    // The slot goes back when the lease is dropped.
    drop(permit);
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
            .acquire(Profile::write())
            .await
            .expect("the pool is empty");

        // Nice-to-have work does not wait for a busy pool: it is turned away at once. This
        // is `try_acquire`.
        let prefetch = Profile::read().with_priority(Priority::BestEffort);
        assert_eq!(pool.acquire(prefetch).await.err(), Some(Error::Rejected));

        // Five callers get in line, the least urgent first.
        let arrivals = [
            Priority::Background,
            Priority::Background,
            Priority::Interactive,
            Priority::Interactive,
            Priority::Critical,
        ];
        let in_line = Arc::new(Barrier::new(arrivals.len() + 1));
        let ran = Arc::new(Mutex::new(Vec::new()));
        let mut callers = Vec::new();
        for priority in arrivals {
            callers.push(tokio::spawn(work(
                pool.clone(),
                priority,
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

        // They ran in order of priority, not of arrival.
        let ran = ran.lock().unwrap().clone();
        println!("arrived: {arrivals:?}");
        println!("ran:     {ran:?}");
        assert_eq!(
            ran,
            [
                Priority::Critical,
                Priority::Interactive,
                Priority::Interactive,
                Priority::Background,
                Priority::Background,
            ]
        );

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

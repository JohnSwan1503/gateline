//! One query for many lookups: the N+1 problem.
//!
//! A page shows fifty posts, and each wants its author's name. Written the obvious way that
//! is fifty queries, one for each `load(author)`. Here the callers still write
//! `load(author)`, and the pool gathers what is asked for at the same moment into one
//! `WHERE id IN (...)`.
//!
//! ```sh
//! cargo run --example dataloader --features tokio
//! ```

use std::{
    collections::HashMap,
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
    Outcome,
    Pool,
    Submission,
    profile::{
        Effect,
        Hold,
        Profile,
        Sharing,
        Urgency,
    },
};

/// A read that may share a round trip with other reads, each with an answer of its own.
const LOAD: Profile = Profile::new(
    Effect::ReadOnly,
    Hold::Brief,
    Sharing::Batchable,
    Urgency::Interactive,
);

/// The database. It counts its round trips.
#[derive(Default)]
struct Database {
    queries: AtomicUsize,
}

impl Database {
    /// `SELECT id, name FROM users WHERE id IN (...)`. There are a thousand users.
    async fn users_by_id(&self, ids: &[u64]) -> HashMap<u64, String> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(2)).await;
        ids.iter()
            .filter(|&&id| id < 1_000)
            .map(|&id| (id, format!("user {id}")))
            .collect()
    }
}

/// The pool carries a user's id to the database and a name back.
type Users = Pool<u64, String>;

/// The name of user `id`, or `None` if there is no such user.
async fn load(users: &Users, id: u64) -> Option<String> {
    let asked = Submission::new(LOAD, id)
        // Everything with this key may go in one batch.
        .keyed_by("users")
        // A hundred ids to a query at most.
        .sharing_at_most(100);
    match users.submit(asked).await {
        Outcome::Done(name) => Some(String::clone(&name)),
        // The query ran and had no row for this id.
        Outcome::Unanswered => None,
        // The pool turned the lookup away, or had no room for it.
        Outcome::Refused | Outcome::Full => None,
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let database = Arc::new(Database::default());

        let queried = database.clone();
        let (users, scheduler) = Pool::builder(4)
            // A batch waits up to a millisecond for more lookups to join it.
            .batch_hold(Duration::from_millis(1))
            // The pool calls this with each batch, once it has a slot. It starts a task
            // that runs the one query and gives every lookup its own row.
            .spawn_tokio_with(move |users: &Users, departure| {
                let (users, database) = (users.clone(), queried.clone());
                tokio::spawn(async move {
                    let batch = users.job(departure);
                    // Each lookup aboard, with the id it asked for.
                    let lookups: Vec<_> = batch
                        .members()
                        .filter_map(|lookup| Some((lookup.payload()?, lookup)))
                        .collect();
                    let ids: Vec<u64> = lookups.iter().map(|&(id, _)| id).collect();
                    let mut names = database.users_by_id(&ids).await;
                    for (id, lookup) in &lookups {
                        if let Some(name) = names.remove(id) {
                            let _ = lookup.answer(name);
                        }
                    }
                    // As `batch` is dropped every lookup is told, and the slot goes back:
                    // here, or if the query panics.
                });
            });

        // Fifty posts, each asking for its author on its own.
        let mut posts = Vec::new();
        for author in 0..50 {
            let users = users.clone();
            posts.push(tokio::spawn(async move { load(&users, author).await }));
        }
        for (author, post) in posts.into_iter().enumerate() {
            assert_eq!(post.await.unwrap(), Some(format!("user {author}")));
        }
        // And one for a user that does not exist.
        assert_eq!(load(&users, 4_242).await, None);

        let queries = database.queries.load(Ordering::Relaxed);
        println!("51 lookups, {queries} queries");
        assert!(queries < 51, "lookups shared their queries");

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

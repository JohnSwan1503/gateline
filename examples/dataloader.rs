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
    profile::Profile,
};

/// The database. It counts its queries.
#[derive(Default)]
struct Database {
    queries: AtomicUsize,
}

impl Database {
    /// `SELECT id, name FROM users WHERE id IN (...)`. There are a thousand users.
    async fn users_by_id(&self, ids: &[u64]) -> HashMap<u64, String> {
        assert!(ids.is_sorted_by(|a, b| a < b), "asked for each id once");
        self.queries.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(2)).await;
        ids.iter()
            .filter(|&&id| id < 1_000)
            .map(|&id| (id, format!("user {id}")))
            .collect()
    }
}

/// The pool carries a user's id to the database, and back a name, or that there is no such
/// user.
type Users = Pool<u64, Option<String>>;

/// No query responded to the lookup: the pool had no room for it or rejected it, or the
/// query's task ended before it had a response.
#[derive(Debug, PartialEq)]
struct Unavailable;

/// The name of user `id`, or `None` if there is no such user.
async fn load(users: &Users, id: u64) -> Result<Option<String>, Unavailable> {
    // A read that may share a query with other reads, each with a response of its own.
    let asked = Submission::new(Profile::read_batched(), id)
        // Everything with this key may go in one batch.
        .with_hashed_key("users")
        // A hundred ids to a query at most.
        .with_max_batch_size(100);
    match users.submit(asked).await {
        // The query ran, and this is what it had for this id: a name, or no row.
        Outcome::Done(name) => Ok(Option::clone(&name)),
        // Nothing was said of this id, which is not the same as no such user. Nor is a
        // lookup the pool rejected, or had no room for.
        Outcome::NoResponse | Outcome::Rejected | Outcome::Closed | Outcome::Full => {
            Err(Unavailable)
        }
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
            .batch_linger(Duration::from_millis(1))
            // The pool calls this with each batch, once it has a slot. It starts a task
            // that runs the one query and gives every lookup its own row.
            .spawn_tokio_with(move |users: &Users, dispatch| {
                let (users, database) = (users.clone(), queried.clone());
                tokio::spawn(async move {
                    let batch = users.job(dispatch);
                    // Each lookup that joined, with the id it asked for.
                    let lookups: Vec<_> = batch
                        .members()
                        .filter_map(|lookup| Some((lookup.payload()?, lookup)))
                        .collect();
                    // Two lookups may ask for the same id. The query is sent it once.
                    let mut ids: Vec<u64> = lookups.iter().map(|&(id, _)| id).collect();
                    ids.sort_unstable();
                    ids.dedup();
                    let names = database.users_by_id(&ids).await;
                    // Every lookup is responded to: with its row, or with none.
                    for (id, lookup) in &lookups {
                        let _ = lookup.respond(names.get(id).cloned());
                    }
                    // As `batch` is dropped every lookup is told, and the slot goes back:
                    // here, or if the query panics.
                });
            });

        // Fifty posts by twenty authors, each asking for its author on its own.
        let mut posts = Vec::new();
        for post in 0..50 {
            let (users, author) = (users.clone(), post % 20);
            posts.push(tokio::spawn(
                async move { (author, load(&users, author).await) },
            ));
        }
        for post in posts {
            let (author, name) = post.await.unwrap();
            assert_eq!(name, Ok(Some(format!("user {author}"))));
        }
        // And one for a user that does not exist.
        assert_eq!(load(&users, 4_242).await, Ok(None));

        let queries = database.queries.load(Ordering::Relaxed);
        println!("51 lookups, {queries} queries");
        assert!(queries < 51, "lookups shared their queries");

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

//! In front of a database's connections.
//!
//! Four connections, and a slot for each: whoever holds slot 3 uses connection 3. One pool
//! stands in front of all of them, whatever a piece of work returns:
//!
//! - a count is the same whoever asks: asked twenty times at once, it runs once, and every
//!   caller reads the number;
//! - a user by id is shared the same way and is another type, through the same pool;
//! - the authors of a page of posts are looked up one by one by the code that wants them,
//!   and the pool gathers the lookups into one query, each with a row of its own;
//! - a write takes a connection for itself;
//! - a migration needs the database to itself: the pool stops letting work in, waits for
//!   what is running to finish, runs the migration alone, and opens again;
//! - a health check bypasses a migration, so the database does not look dead meanwhile;
//! - a subscription, which would keep its connection for good, is rejected.
//!
//! ```sh
//! cargo run --example database --features tokio
//! ```
//!
//! Built with the `metrics` feature as well, the pool says at the end what it did.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    time::Duration,
};

use gateline::{
    DynamicPool,
    Error,
    Submission,
    WorkError,
    profile::{
        Access,
        Hold,
        Priority,
        Profile,
        Sharing,
    },
};

/// A subscription: it ends only when the client goes away.
const LISTEN: Profile = Profile::new(
    Access::Read,
    Hold::OpenEnded,
    Sharing::Unshared,
    Priority::Interactive,
);

/// A row of `users`.
#[derive(Debug, Clone, PartialEq)]
struct User {
    id: u64,
    name: String,
}

/// Why a caller has no rows.
#[derive(Debug, PartialEq)]
enum Failed {
    /// The pool had no room for another caller, or rejected this one.
    Unavailable,
    /// The database ran the query and said this.
    Query(&'static str),
}

impl From<Error> for Failed {
    fn from(_: Error) -> Failed {
        Failed::Unavailable
    }
}

impl From<WorkError<&'static str>> for Failed {
    fn from(error: WorkError<&'static str>) -> Failed {
        // The work's own error, or the pool's reason if the work never ran.
        error.into_work().map_or(Failed::Unavailable, Failed::Query)
    }
}

struct Connection {
    id: usize,
}

impl Connection {
    /// Send `sql` and wait for the database: the rows are whatever the caller makes of it.
    async fn query(&self, sql: &str, takes: Duration) -> String {
        tokio::time::sleep(takes).await;
        format!("{sql} -- on connection {}", self.id)
    }
}

struct Database {
    /// A slot for each connection, and work of any type through them.
    pool: DynamicPool,
    connections: Vec<Connection>,
    queries: AtomicUsize,
    /// Ordinary work running now, and whether a migration is.
    running: AtomicUsize,
    migrating: AtomicBool,
}

impl Database {
    /// Slots are numbered from one.
    fn connection(&self, slot: u16) -> &Connection {
        &self.connections[usize::from(slot) - 1]
    }

    /// One ordinary query, on the connection of a slot the caller holds.
    async fn run(&self, slot: u16, sql: &str) -> String {
        assert!(
            !self.migrating.load(Ordering::SeqCst),
            "nothing ordinary bypasses a migration"
        );
        self.queries.fetch_add(1, Ordering::SeqCst);
        self.running.fetch_add(1, Ordering::SeqCst);
        let rows = self
            .connection(slot)
            .query(sql, Duration::from_millis(5))
            .await;
        self.running.fetch_sub(1, Ordering::SeqCst);
        rows
    }

    /// How many orders there are. Callers that ask at the same moment share one run of the
    /// query, and each is handed the number.
    async fn count_orders(&self) -> Result<u64, Failed> {
        let asked = Submission::from(Profile::read()).with_hashed_key("count of orders");
        let count = self.pool.try_share(asked, |slot| async move {
            self.run(slot, "SELECT count(*) FROM orders").await;
            Ok::<u64, &'static str>(1_204)
        });
        Ok(count.await?)
    }

    /// The user with this id. Shared like the count, and another type: the response's type
    /// is part of what the work is, so nobody who asks for a user is handed a count,
    /// whatever key each was given. There are a thousand users.
    async fn get_user(&self, id: u64) -> Result<User, Failed> {
        let asked = Submission::from(Profile::read()).with_key(id);
        let user = self.pool.try_share(asked, |slot| async move {
            self.run(slot, "SELECT id, name FROM users WHERE id = $1")
                .await;
            match id {
                1..1_000 => Ok(User {
                    id,
                    name: format!("user {id}"),
                }),
                // The caller that ran the query is told. Whoever shared the run asks again.
                _ => Err("no such user"),
            }
        });
        Ok(user.await?)
    }

    /// The name of the author with this id, or `None` if there is none: one lookup, written
    /// as one. The pool gathers the lookups made at the same moment, and whichever caller is
    /// given the slot runs one query for all of them and hands each its own row.
    async fn load_author(&self, id: u64) -> Result<Option<String>, Failed> {
        // A read that may share a query with other reads, each with a response of its own.
        let asked = Submission::new(Profile::read_batched(), id)
            // Everything with this key may go in one batch.
            .with_hashed_key("authors by id")
            // A hundred ids to a query at most.
            .with_max_batch_size(100);
        let name = self.pool.try_batch(asked, async |slot, batch| {
            // Two lookups may ask for the same id. The query is sent it once.
            let mut ids: Vec<u64> = batch.payloads().copied().collect();
            ids.sort_unstable();
            ids.dedup();
            let names = self.authors_by_id(slot, &ids).await?;
            // Every lookup is responded to: with its row, or with none.
            batch.respond_each(|id| names.get(id).cloned());
            Ok::<(), &'static str>(())
        });
        Ok(name.await?)
    }

    /// `SELECT id, name FROM authors WHERE id IN (...)`. There are twenty authors.
    async fn authors_by_id(
        &self,
        slot: u16,
        ids: &[u64],
    ) -> Result<HashMap<u64, String>, &'static str> {
        self.run(slot, "SELECT id, name FROM authors WHERE id = ANY($1)")
            .await;
        Ok(ids
            .iter()
            .filter(|&&id| id < 20)
            .map(|&id| (id, format!("author {id}")))
            .collect())
    }

    /// A write: a connection of its own, for as long as the permit is held.
    async fn write(&self, sql: &str) -> Result<String, Failed> {
        let permit = self.pool.acquire(Profile::write()).await?;
        Ok(self.run(permit.slot(), sql).await)
    }

    /// A migration: alone in the database from the moment the permit is granted.
    async fn migrate(&self, sql: &str) -> Result<String, Failed> {
        let permit = self.pool.acquire(Profile::exclusive()).await?;
        assert_eq!(
            self.running.load(Ordering::SeqCst),
            0,
            "everything else has finished"
        );
        self.migrating.store(true, Ordering::SeqCst);
        let done = self
            .connection(permit.slot())
            .query(sql, Duration::from_millis(40))
            .await;
        self.migrating.store(false, Ordering::SeqCst);
        // Dropping the permit opens the pool again.
        Ok(done)
    }

    /// A health check: brief, and it waits behind nothing. Says whether it ran while a
    /// migration did.
    async fn ping(&self) -> Result<bool, Failed> {
        let permit = self.pool.acquire(Profile::critical()).await?;
        self.connection(permit.slot())
            .query("SELECT 1", Duration::from_millis(1))
            .await;
        Ok(self.migrating.load(Ordering::SeqCst))
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = DynamicPool::builder(4)
            // A batch waits up to a millisecond for more lookups to join it.
            .batch_linger(Duration::from_millis(1))
            .spawn_tokio();
        let database = Arc::new(Database {
            pool,
            connections: (1..=4).map(|id| Connection { id }).collect(),
            queries: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            migrating: AtomicBool::new(false),
        });

        // Twenty callers ask for the count at once, and twenty for user 7.
        let mut counts = Vec::new();
        let mut users = Vec::new();
        for _ in 0..20 {
            let (counting, looking) = (database.clone(), database.clone());
            counts.push(tokio::spawn(async move { counting.count_orders().await }));
            users.push(tokio::spawn(async move { looking.get_user(7).await }));
        }
        for count in counts {
            assert_eq!(count.await.unwrap(), Ok(1_204));
        }
        for user in users {
            let user = user.await.unwrap().unwrap();
            assert_eq!((user.id, user.name.as_str()), (7, "user 7"));
        }
        let queries = database.queries.swap(0, Ordering::SeqCst);
        println!("20 counts and 20 lookups of one user ran {queries} queries");
        assert!(queries < 40, "reads were shared");
        // A query that fails is its caller's to hear of.
        assert_eq!(
            database.get_user(4_242).await,
            Err(Failed::Query("no such user"))
        );
        database.queries.store(0, Ordering::SeqCst);

        // Fifty posts by twenty authors, each asking for its author on its own.
        let mut posts = Vec::new();
        for post in 0..50 {
            let (database, author) = (database.clone(), post % 20);
            posts.push(tokio::spawn(async move {
                (author, database.load_author(author).await)
            }));
        }
        for post in posts {
            let (author, name) = post.await.unwrap();
            assert_eq!(name, Ok(Some(format!("author {author}"))));
        }
        // And one for an author that does not exist.
        assert_eq!(database.load_author(4_242).await, Ok(None));
        let queries = database.queries.swap(0, Ordering::SeqCst);
        println!("51 lookups of authors ran {queries} queries");
        assert!(queries < 51, "lookups shared their queries");

        // Eight writes are under way when a migration is asked for.
        let spawn_write = |row: usize| {
            let database = database.clone();
            tokio::spawn(async move {
                database
                    .write(&format!("INSERT INTO orders VALUES ({row})"))
                    .await
                    .unwrap()
            })
        };
        let mut writers: Vec<_> = (0..8).map(spawn_write).collect();
        let migration = {
            let database = database.clone();
            tokio::spawn(async move {
                database
                    .migrate("ALTER TABLE orders ADD COLUMN note text")
                    .await
                    .unwrap()
            })
        };

        // Wait for the migration to have the database to itself.
        while !database.migrating.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // A write that comes now waits for the migration to end: `run` checks.
        writers.push(spawn_write(8));
        // A health check does not.
        let bypassed = database.ping().await.unwrap();
        println!("the health check bypassed the migration: {bypassed}");
        assert!(bypassed);

        migration.await.unwrap();
        for writer in writers {
            writer.await.unwrap();
        }
        println!("9 writes and a migration, never at the same time");

        // A subscription would hold a connection for good, so the pool will not give it one.
        // It wants a connection of its own, outside the pool.
        let listen = database.pool.acquire(LISTEN).await;
        println!("a subscription was rejected: {}", listen.is_err());
        assert!(matches!(listen, Err(Error::Rejected)));

        assert_eq!(database.pool.status().busy(), 0, "every connection is back");

        // What the pool did, in its own count.
        #[cfg(feature = "metrics")]
        {
            let metrics = database.pool.metrics();
            println!(
                "the pool: {} requests shared a run, {} joined a batch, {} rejected, {} told \
                 it was full, {} drain, {} waiting now",
                metrics.coalesced,
                metrics.batched,
                metrics.rejected,
                metrics.full,
                metrics.exclusive_drains,
                metrics.total_waiting(),
            );
            assert!(metrics.coalesced > 0 && metrics.batched > 0);
            assert_eq!((metrics.rejected, metrics.full), (1, 0));
            assert_eq!((metrics.exclusive_drains, metrics.drain_timeouts), (1, 0));
        }

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

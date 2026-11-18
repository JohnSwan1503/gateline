//! In front of a database's connections.
//!
//! Four connections, and a slot for each: whoever holds slot 3 uses connection 3. What each
//! kind of work asks of the pool:
//!
//! - a write takes a connection for itself;
//! - a read is shared: the same query asked twenty times at once runs once;
//! - a migration needs the database to itself: the pool stops letting work in, waits for
//!   what is running to finish, runs the migration alone, and opens again;
//! - a health check is let past a migration, so the database does not look dead meanwhile;
//! - a subscription, which would keep its connection for good, is turned away.
//!
//! ```sh
//! cargo run --example database --features tokio
//! ```

use std::{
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
    Pool,
    Submission,
    Turn,
    profile::{
        Effect,
        Hold,
        Profile,
        Sharing,
        Urgency,
    },
};

/// A schema change: it needs the pool to itself, and takes a while.
const MIGRATION: Profile = Profile::new(
    Effect::Exclusive,
    Hold::Long,
    Sharing::Singular,
    Urgency::Interactive,
);

/// A subscription: it ends only when the client goes away.
const LISTEN: Profile = Profile::new(
    Effect::ReadOnly,
    Hold::OpenEnded,
    Sharing::Singular,
    Urgency::Interactive,
);

/// A health check: brief, and it must not wait behind anything.
const PING: Profile = Profile::read().with_urgency(Urgency::Critical);

struct Connection {
    id: usize,
}

impl Connection {
    async fn query(&self, sql: &str, takes: Duration) -> String {
        tokio::time::sleep(takes).await;
        format!("{sql} -- on connection {}", self.id)
    }
}

struct Database {
    /// A slot for each connection. It carries nothing, and answers a query's result.
    pool: Pool<(), String>,
    connections: Vec<Connection>,
    queries: AtomicUsize,
    /// Ordinary work running now, and whether a migration is.
    running: AtomicUsize,
    migrating: AtomicBool,
}

/// The pool had no room for another caller, or turned this one away.
#[derive(Debug)]
struct Unavailable;

impl Database {
    /// Slots are numbered from one.
    fn connection(&self, slot: u16) -> &Connection {
        &self.connections[usize::from(slot) - 1]
    }

    /// One ordinary query, on the connection of a slot the caller holds.
    async fn run(&self, slot: u16, sql: &str) -> String {
        assert!(
            !self.migrating.load(Ordering::SeqCst),
            "nothing ordinary runs beside a migration"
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

    /// A write: a connection of its own, for as long as the lease is held.
    async fn write(&self, sql: &str) -> Result<String, Unavailable> {
        let lease = self
            .pool
            .lease(Profile::write())
            .map_err(|_| Unavailable)?
            .await
            .ok_or(Unavailable)?;
        Ok(self.run(lease.slot(), sql).await)
    }

    /// A read: callers asking the same query at the same moment share one run of it.
    async fn read(&self, sql: &str) -> Result<String, Unavailable> {
        loop {
            let asked = Submission::new(Profile::read(), ()).keyed_by(sql);
            match self.pool.enter(asked).map_err(|_| Unavailable)?.await {
                Turn::Lead(lead) => {
                    let rows = self.run(lead.slot(), sql).await;
                    let _ = lead.answer(rows.clone());
                    lead.finish();
                    return Ok(rows);
                }
                Turn::Done(rows) => return Ok(String::clone(&rows)),
                Turn::Unanswered => continue,
                Turn::Refused => return Err(Unavailable),
            }
        }
    }

    /// A migration: alone in the database from the moment the lease is granted.
    async fn migrate(&self, sql: &str) -> Result<String, Unavailable> {
        let lease = self
            .pool
            .lease(MIGRATION)
            .map_err(|_| Unavailable)?
            .await
            .ok_or(Unavailable)?;
        assert_eq!(
            self.running.load(Ordering::SeqCst),
            0,
            "everything else has finished"
        );
        self.migrating.store(true, Ordering::SeqCst);
        let done = self
            .connection(lease.slot())
            .query(sql, Duration::from_millis(40))
            .await;
        self.migrating.store(false, Ordering::SeqCst);
        // Dropping the lease opens the pool again.
        Ok(done)
    }

    /// A health check. Says whether it ran while a migration did.
    async fn ping(&self) -> Result<bool, Unavailable> {
        let lease = self
            .pool
            .lease(PING)
            .map_err(|_| Unavailable)?
            .await
            .ok_or(Unavailable)?;
        self.connection(lease.slot())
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
        let (pool, scheduler) = Pool::builder(4).spawn_tokio();
        let database = Arc::new(Database {
            pool,
            connections: (1..=4).map(|id| Connection { id }).collect(),
            queries: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            migrating: AtomicBool::new(false),
        });

        // Twenty callers ask the same thing at once.
        let mut readers = Vec::new();
        for _ in 0..20 {
            let database = database.clone();
            readers.push(tokio::spawn(async move {
                database.read("SELECT count(*) FROM orders").await.unwrap()
            }));
        }
        for reader in readers {
            assert!(
                reader
                    .await
                    .unwrap()
                    .starts_with("SELECT count(*) FROM orders")
            );
        }
        let queries = database.queries.swap(0, Ordering::SeqCst);
        println!("20 identical reads ran {queries} queries");
        assert!(queries < 20, "reads were shared");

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
        let beside = database.ping().await.unwrap();
        println!("the health check ran beside the migration: {beside}");
        assert!(beside);

        migration.await.unwrap();
        for writer in writers {
            writer.await.unwrap();
        }
        println!("9 writes and a migration, never at the same time");

        // A subscription would hold a connection for good, so the pool will not give it one.
        // It wants a connection of its own, outside the pool.
        let listen = database.pool.lease(LISTEN).unwrap().await;
        println!("a subscription was turned away: {}", listen.is_none());
        assert!(listen.is_none());

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

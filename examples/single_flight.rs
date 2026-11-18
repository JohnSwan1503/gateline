//! Filling a cache without a stampede.
//!
//! Three hundred callers want three pages that are not in the cache yet. Left alone, each
//! would see a miss and fetch its page, three hundred fetches for three answers. Here the
//! first caller for a page fetches it and everyone else who asks meanwhile is handed that
//! one answer. The same pool bounds how many fetches run at once: two.
//!
//! ```sh
//! cargo run --example single_flight --features tokio
//! ```

use std::{
    collections::HashMap,
    sync::{
        Arc,
        RwLock,
        atomic::{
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
    profile::Profile,
};

/// The slow thing behind the cache. It counts what it is asked to do.
#[derive(Default)]
struct Upstream {
    fetches: AtomicUsize,
    at_once: AtomicUsize,
    most_at_once: AtomicUsize,
}

impl Upstream {
    async fn fetch(&self, url: &str) -> String {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        let at_once = self.at_once.fetch_add(1, Ordering::Relaxed) + 1;
        self.most_at_once.fetch_max(at_once, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(20)).await;
        self.at_once.fetch_sub(1, Ordering::Relaxed);
        format!("<the page at {url}>")
    }
}

struct Pages {
    /// What has been fetched. The pool shares fetches that are under way and keeps nothing
    /// afterwards, so finished answers live here. A real cache (moka, quick_cache) goes in
    /// this field.
    cache: RwLock<HashMap<String, String>>,
    /// A slot for each fetch that may run at once. It carries nothing, and answers a page.
    pool: Pool<(), String>,
    upstream: Upstream,
}

impl Pages {
    fn cached(&self, url: &str) -> Option<String> {
        self.cache.read().unwrap().get(url).cloned()
    }

    /// The page at `url`: from the cache, or fetched once however many ask at once. `None`
    /// if the pool has no room for another caller to wait.
    async fn get(&self, url: &str) -> Option<String> {
        loop {
            if let Some(page) = self.cached(url) {
                return Some(page);
            }
            // The same key is the same work.
            let asked = Submission::new(Profile::read(), ()).keyed_by(url);
            match self.pool.enter(asked).await {
                // First to ask: this caller holds a slot, and does the work for everyone.
                Turn::Lead(lead) => {
                    // Someone may have finished the same fetch between the look at the
                    // cache above and this caller's turn.
                    let page = match self.cached(url) {
                        Some(page) => page,
                        None => {
                            let page = self.upstream.fetch(url).await;
                            self.cache
                                .write()
                                .unwrap()
                                .insert(url.to_string(), page.clone());
                            page
                        }
                    };
                    let _ = lead.answer(page.clone());
                    lead.finish();
                    return Some(page);
                }
                // Someone else fetched it. Their answer is read where they left it.
                Turn::Done(page) => return Some(String::clone(&page)),
                // Whoever was fetching went away before answering: ask again.
                Turn::Unanswered => continue,
                // The pool turned this caller away, or had no room for it to wait.
                Turn::Refused | Turn::Full => return None,
            }
        }
    }
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pool, scheduler) = Pool::builder(2)
            // Room for every caller to wait.
            .room_for(1_000)
            // A caller may join a fetch that started up to a second ago. The default is a
            // millisecond, which suits answers that go stale quickly.
            .ride_window(Duration::from_secs(1))
            .spawn_tokio();
        let pages = Arc::new(Pages {
            cache: RwLock::default(),
            pool,
            upstream: Upstream::default(),
        });

        let urls = ["/home", "/pricing", "/docs"];
        let mut callers = Vec::new();
        for caller in 0..300 {
            let (pages, url) = (pages.clone(), urls[caller % urls.len()]);
            callers.push(tokio::spawn(async move {
                let page = pages.get(url).await.expect("room to wait");
                assert_eq!(page, format!("<the page at {url}>"));
            }));
        }
        for caller in callers {
            caller.await.unwrap();
        }

        let fetches = pages.upstream.fetches.load(Ordering::Relaxed);
        let most_at_once = pages.upstream.most_at_once.load(Ordering::Relaxed);
        println!("300 callers, {} pages", urls.len());
        println!("fetches:              {fetches}");
        println!("most fetches at once: {most_at_once}");
        assert_eq!(fetches, urls.len(), "one fetch a page");
        assert!(most_at_once <= 2, "never more than the pool's slots");

        scheduler.stop();
        scheduler.join().await.unwrap();
    });
}

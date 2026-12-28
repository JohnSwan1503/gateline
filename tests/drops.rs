//! Every payload and response the pool is handed is dropped exactly once: across unshared
//! requests, ones left with no response, keyed followers, an explicit follow, a cancellation, and
//! a ticket that is forgotten (its cells must go with the pool), for a plain response, an
//! over-aligned response, and ZSTs. And the same of a pool that erases its types, where each
//! value lies inline or in a box by its size and alignment: shared, batched, failed, given up,
//! left unread and forgotten. Meant for Miri, which also checks alignment of the in-place
//! references and leaks.
use std::{
    future::Future,
    mem,
    pin::{
        Pin,
        pin,
    },
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering::SeqCst,
        },
    },
    task::{
        Context,
        Poll,
        Waker,
    },
    time::Instant,
};

use gateline::{
    DynamicBatch,
    DynamicPool,
    Erased,
    Outcome,
    Policy,
    Pool,
    Scheduler,
    Submission,
    WorkError,
    profile::Profile,
};

#[derive(Default)]
struct Counts {
    pay_made: AtomicUsize,
    pay_dropped: AtomicUsize,
    resp_made: AtomicUsize,
    resp_dropped: AtomicUsize,
}

struct Pay {
    c: Arc<Counts>,
    v: Box<u64>,
}
impl Pay {
    fn new(c: &Arc<Counts>, v: u64) -> Pay {
        c.pay_made.fetch_add(1, SeqCst);
        Pay {
            c: Arc::clone(c),
            v: Box::new(v),
        }
    }
}
impl Drop for Pay {
    fn drop(&mut self) {
        self.c.pay_dropped.fetch_add(1, SeqCst);
    }
}

trait MakeResp: Sized + Send + Sync + 'static {
    fn make(c: &Arc<Counts>, v: u64) -> Self;
    fn value(&self) -> u64;
}

struct Resp {
    c: Arc<Counts>,
    v: Box<u64>,
}
impl MakeResp for Resp {
    fn make(c: &Arc<Counts>, v: u64) -> Self {
        c.resp_made.fetch_add(1, SeqCst);
        Resp {
            c: Arc::clone(c),
            v: Box::new(v),
        }
    }
    fn value(&self) -> u64 {
        *self.v
    }
}
impl Drop for Resp {
    fn drop(&mut self) {
        self.c.resp_dropped.fetch_add(1, SeqCst);
    }
}

#[repr(align(256))]
struct OverResp {
    c: Arc<Counts>,
    v: Box<u64>,
}
impl MakeResp for OverResp {
    fn make(c: &Arc<Counts>, v: u64) -> Self {
        c.resp_made.fetch_add(1, SeqCst);
        OverResp {
            c: Arc::clone(c),
            v: Box::new(v),
        }
    }
    fn value(&self) -> u64 {
        *self.v
    }
}
impl Drop for OverResp {
    fn drop(&mut self) {
        self.c.resp_dropped.fetch_add(1, SeqCst);
    }
}

fn poll_now<'a, Res: MakeResp>(t: &mut gateline::Ticket<'a, Pay, Res>) -> Outcome<'a, Pay, Res> {
    let mut cx = Context::from_waker(Waker::noop());
    match t.poll(&mut cx) {
        Poll::Ready(o) => o,
        Poll::Pending => panic!("still pending"),
    }
}

fn scenario<Res: MakeResp>() {
    let c = Arc::new(Counts::default());
    {
        let (pool, mut scheduler) = Pool::<Pay, Res>::new(2, 16, Policy::for_slots(2));
        let now = Instant::now();
        let mut a = pool.submit(Submission::new(Profile::write(), Pay::new(&c, 1)));
        let mut b = pool.submit(Submission::new(Profile::write(), Pay::new(&c, 2)));
        let mut leader = pool.submit(Submission::new(Profile::read(), Pay::new(&c, 3)).with_key(7));
        let mut follower =
            pool.submit(Submission::new(Profile::read(), Pay::new(&c, 4)).with_key(7));
        let cancelled = pool.submit(Submission::new(Profile::write(), Pay::new(&c, 5)));
        let forgotten = pool.submit(Submission::new(Profile::write(), Pay::new(&c, 6)));
        let mut explicit = pool.follow(&a);
        drop(cancelled);
        let (b_index, forgotten_index) = (b.index(), forgotten.index());
        let mut ran = 0;
        for _ in 0..16 {
            let mut dispatches = Vec::new();
            scheduler.tick(now, &mut |d| dispatches.push(d));
            for d in dispatches {
                for m in pool.members(&d) {
                    if m != d.leader || m == forgotten_index {
                        continue; // followers' and the forgotten one's payloads stay in their cells
                    }
                    let p = pool.payload(m).expect("the leader's payload");
                    if m != b_index {
                        let v = *p.v + 100;
                        assert!(pool.respond(m, Res::make(&c, v)).is_ok());
                    }
                    drop(p);
                }
                pool.complete(&d);
                ran += 1;
            }
            if ran >= 4 && pool.status().busy() == 0 && scheduler.waiting() == 0 {
                // one more tick to retire and finish
                scheduler.tick(now, &mut |_| panic!("nothing left to dispatch"));
                break;
            }
        }
        assert_eq!(ran, 4, "a, b, the keyed pair, and the forgotten one");
        let Outcome::Done(resp_a) = poll_now(&mut a) else {
            panic!("a has its response")
        };
        assert_eq!(resp_a.value(), 101);
        let Outcome::Done(resp_x) = poll_now(&mut explicit) else {
            panic!("the follower reads a")
        };
        assert!(std::ptr::eq(&*resp_a, &*resp_x), "read in place");
        assert!(matches!(poll_now(&mut b), Outcome::NoResponse));
        let Outcome::Done(resp_l) = poll_now(&mut leader) else {
            panic!("leader has its response")
        };
        let Outcome::Done(resp_r) = poll_now(&mut follower) else {
            panic!("follower has its response")
        };
        assert!(std::ptr::eq(&*resp_l, &*resp_r));
        assert_eq!(resp_r.value(), 103);
        let resp_l2 = resp_l.clone();
        drop(leader);
        drop(resp_l);
        drop(a);
        drop(resp_x);
        drop(follower);
        assert_eq!(resp_l2.value(), 103);
        assert_eq!(resp_a.value(), 101);
        drop(resp_r);
        drop(resp_l2);
        drop(explicit);
        drop(resp_a);
        drop(b);
        mem::forget(forgotten);
        // Everything but the forgotten request's payload is gone by now.
        assert_eq!(c.pay_made.load(SeqCst), 6);
        assert_eq!(c.pay_dropped.load(SeqCst), 5, "all but the forgotten one's");
        assert_eq!(c.resp_made.load(SeqCst), 2);
        assert_eq!(c.resp_dropped.load(SeqCst), 2);
        drop(scheduler);
        drop(pool);
    }
    assert_eq!(
        c.pay_dropped.load(SeqCst),
        c.pay_made.load(SeqCst),
        "payloads"
    );
    assert_eq!(
        c.resp_dropped.load(SeqCst),
        c.resp_made.load(SeqCst),
        "responses"
    );
    assert_eq!(Arc::strong_count(&c), 1);
}

#[test]
fn drops_plain_response() {
    scenario::<Resp>();
}

#[test]
fn drops_over_aligned_response() {
    scenario::<OverResp>();
}

static ZP: AtomicUsize = AtomicUsize::new(0);
struct ZPay;
impl Drop for ZPay {
    fn drop(&mut self) {
        ZP.fetch_add(1, SeqCst);
    }
}

#[test]
fn drops_zst() {
    {
        let (pool, mut scheduler) = Pool::<ZPay, ()>::new(1, 4, Policy::for_slots(1));
        let now = Instant::now();
        let mut t = pool.submit(Submission::new(Profile::write(), ZPay));
        let left = pool.submit(Submission::new(Profile::write(), ZPay));
        mem::forget(left);
        let mut dispatches = Vec::new();
        scheduler.tick(now, &mut |d| dispatches.push(d));
        assert_eq!(dispatches.len(), 1);
        for d in dispatches {
            for m in pool.members(&d) {
                drop(pool.payload(m));
                assert!(pool.respond(m, ()).is_ok());
            }
            pool.complete(&d);
        }
        scheduler.tick(now, &mut |d| pool.complete(&d));
        scheduler.tick(now, &mut |_| {});
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Outcome::Done(response)) = t.poll(&mut cx) else {
            panic!("done")
        };
        let () = *response;
        drop(response);
        drop(t);
    }
    assert_eq!(ZP.load(SeqCst), 2);
}

// A pool that erases its types: every value handed to a `DynamicPool` goes in as an `Erased`,
// inline or boxed by its size and alignment, and is dropped exactly once all the same.

impl Clone for Pay {
    fn clone(&self) -> Pay {
        Pay::new(&self.c, *self.v)
    }
}

impl Clone for Resp {
    fn clone(&self) -> Resp {
        Resp::make(&self.c, *self.v)
    }
}

impl Clone for OverResp {
    fn clone(&self) -> OverResp {
        OverResp::make(&self.c, *self.v)
    }
}

/// A response of five words: past what lies inline, at a word's alignment, so it is boxed.
struct BigResp {
    c: Arc<Counts>,
    v: Box<u64>,
    _more: [usize; 3],
}
impl MakeResp for BigResp {
    fn make(c: &Arc<Counts>, v: u64) -> Self {
        c.resp_made.fetch_add(1, SeqCst);
        BigResp {
            c: Arc::clone(c),
            v: Box::new(v),
            _more: [0; 3],
        }
    }
    fn value(&self) -> u64 {
        *self.v
    }
}
impl Clone for BigResp {
    fn clone(&self) -> BigResp {
        BigResp::make(&self.c, *self.v)
    }
}
impl Drop for BigResp {
    fn drop(&mut self) {
        self.c.resp_dropped.fetch_add(1, SeqCst);
    }
}

/// What a future that needs no more ticks resolves to.
fn ready<F: Future>(future: Pin<&mut F>) -> F::Output {
    match future.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("still pending"),
    }
}

fn dynamic_scenario<Res: MakeResp + Clone>() {
    let c = Arc::new(Counts::default());
    {
        let (pool, mut scheduler) = DynamicPool::builder(2).max_requests(16).unstarted();
        let now = Instant::now();
        let tick = |scheduler: &mut Scheduler<Erased, Erased>| {
            scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
        };
        let read = Submission::new(Profile::read(), ()).with_key(7);

        // One response for two callers: made once, put in the cell as a clone, and cloned out
        // again for the caller that waited.
        {
            let mut leader = pin!(pool.share(read, |_| async { Res::make(&c, 1) }));
            let mut follower = pin!(pool.share(read, |_| async { Res::make(&c, 2) }));
            tick(&mut scheduler);
            assert_eq!(ready(leader.as_mut()).expect("ran").value(), 1);
            tick(&mut scheduler);
            assert_eq!(ready(follower.as_mut()).expect("read").value(), 1);
            tick(&mut scheduler);
        }
        assert_eq!(
            c.resp_made.load(SeqCst),
            3,
            "the work's, the cell's, the follower's"
        );
        assert_eq!(c.resp_dropped.load(SeqCst), 3);

        // Work that fails puts nothing, and what it made on the way is its own to drop.
        {
            let mut failing = pin!(pool.try_share(read, |_| async {
                drop(Res::make(&c, 3));
                Err::<Res, _>("no")
            }));
            tick(&mut scheduler);
            assert!(matches!(
                ready(failing.as_mut()),
                Err(WorkError::Work("no"))
            ));
            tick(&mut scheduler);
        }

        // A batch whose questions are counted too. Each caller is handed its own response
        // by value; one caller gives up before the batch runs, and its question goes then.
        let lookup = |v: u64| Submission::new(Profile::read_batched(), Pay::new(&c, v)).with_key(5);
        let work = async |_slot: u16, batch: &DynamicBatch<'_, Pay, Res>| {
            batch.respond_each(|pay| Res::make(&c, *pay.v + 100));
        };
        {
            let mut a = pin!(pool.batch(lookup(10), work));
            let mut b = pin!(pool.batch(lookup(20), work));
            drop(Box::pin(pool.batch(lookup(30), work)));
            tick(&mut scheduler);
            assert_eq!(ready(a.as_mut()).expect("ran").value(), 110);
            tick(&mut scheduler);
            assert_eq!(ready(b.as_mut()).expect("read").value(), 120);
            tick(&mut scheduler);
        }
        // And one whose caller goes after the batch has run and before it reads: the response
        // put for it is dropped where it lies.
        {
            let mut a = pin!(pool.batch(lookup(10), work));
            let unread = Box::pin(pool.batch(lookup(20), work));
            tick(&mut scheduler);
            assert_eq!(ready(a.as_mut()).expect("ran").value(), 110);
            tick(&mut scheduler);
            drop(unread);
            tick(&mut scheduler);
        }
        assert_eq!(
            c.pay_dropped.load(SeqCst),
            c.pay_made.load(SeqCst),
            "every question, and every clone of one"
        );
        assert_eq!(c.resp_dropped.load(SeqCst), c.resp_made.load(SeqCst));

        // A caller that is forgotten. What it asked and what was put for it stay in their
        // cells, and go with the pool. Its question is a number, so forgetting it leaks
        // nothing of the caller's own.
        {
            let ids = |id: u64| Submission::new(Profile::read_batched(), id).with_key(6);
            let work = async |_slot: u16, batch: &DynamicBatch<'_, u64, Res>| {
                batch.respond_each(|id| Res::make(&c, *id));
            };
            let mut a = pin!(pool.batch(ids(1), work));
            mem::forget(pool.batch(ids(2), work));
            tick(&mut scheduler);
            assert_eq!(ready(a.as_mut()).expect("ran").value(), 1);
            tick(&mut scheduler);
        }
        assert_eq!(
            c.resp_dropped.load(SeqCst) + 1,
            c.resp_made.load(SeqCst),
            "all but the one put for the forgotten caller"
        );
        drop(scheduler);
        drop(pool);
    }
    assert_eq!(
        c.pay_dropped.load(SeqCst),
        c.pay_made.load(SeqCst),
        "payloads"
    );
    assert_eq!(
        c.resp_dropped.load(SeqCst),
        c.resp_made.load(SeqCst),
        "responses"
    );
    assert_eq!(Arc::strong_count(&c), 1);
}

#[test]
fn drops_erased_inline_response() {
    scenario_is_inline::<Resp>(true);
    dynamic_scenario::<Resp>();
}

#[test]
fn drops_erased_boxed_response() {
    scenario_is_inline::<BigResp>(false);
    dynamic_scenario::<BigResp>();
}

#[test]
fn drops_erased_over_aligned_response() {
    scenario_is_inline::<OverResp>(false);
    dynamic_scenario::<OverResp>();
}

/// The scenarios are named for where the response lies; this keeps the names honest. Three
/// words at a word's alignment is what lies inline.
fn scenario_is_inline<Res>(inline: bool) {
    let fits =
        size_of::<Res>() <= 3 * size_of::<usize>() && align_of::<Res>() <= align_of::<usize>();
    assert_eq!(fits, inline);
}

static ZQ_MADE: AtomicUsize = AtomicUsize::new(0);
static ZQ_DROPPED: AtomicUsize = AtomicUsize::new(0);
static ZR_MADE: AtomicUsize = AtomicUsize::new(0);
static ZR_DROPPED: AtomicUsize = AtomicUsize::new(0);

struct ZQuestion;
impl ZQuestion {
    fn new() -> ZQuestion {
        ZQ_MADE.fetch_add(1, SeqCst);
        ZQuestion
    }
}
impl Clone for ZQuestion {
    fn clone(&self) -> ZQuestion {
        ZQuestion::new()
    }
}
impl Drop for ZQuestion {
    fn drop(&mut self) {
        ZQ_DROPPED.fetch_add(1, SeqCst);
    }
}

struct ZResponse;
impl ZResponse {
    fn new() -> ZResponse {
        ZR_MADE.fetch_add(1, SeqCst);
        ZResponse
    }
}
impl Drop for ZResponse {
    fn drop(&mut self) {
        ZR_DROPPED.fetch_add(1, SeqCst);
    }
}

#[test]
fn drops_erased_zst() {
    {
        let (pool, mut scheduler) = DynamicPool::builder(1).max_requests(4).unstarted();
        let now = Instant::now();
        let asked = || Submission::new(Profile::read_batched(), ZQuestion::new()).with_key(1);
        let work = async |_slot: u16, batch: &DynamicBatch<'_, ZQuestion, ZResponse>| {
            batch.respond_each(|_| ZResponse::new());
        };
        {
            let mut a = pin!(pool.batch(asked(), work));
            let mut b = pin!(pool.batch(asked(), work));
            // Forgotten with its question in hand: that one drop never runs, and nothing
            // else is lost.
            mem::forget(pool.batch(asked(), work));
            scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
            drop(ready(a.as_mut()).expect("ran"));
            scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
            drop(ready(b.as_mut()).expect("read"));
            scheduler.tick(now, &mut |_| unreachable!("callers run their own work"));
        }
        drop(scheduler);
        drop(pool);
    }
    assert_eq!(ZR_MADE.load(SeqCst), 3, "one for each member");
    assert_eq!(ZR_DROPPED.load(SeqCst), 3);
    // Each call makes one question and enters with a clone of it.
    assert_eq!(ZQ_MADE.load(SeqCst), 6);
    assert_eq!(
        ZQ_DROPPED.load(SeqCst),
        5,
        "all but the one the forgotten future held"
    );
}

/// A pool under the driver whose callers dispatch, made by the builder, which lends the
/// dispatch its pool: what the dispatch captured goes with the pool, and so does every payload
/// and response on the way, a response nobody read and one whose ticket was forgotten among
/// them. The counts are checked here and not left to a leak check, which the runtime's own
/// threads would fail.
#[cfg(feature = "tokio")]
#[test]
fn drops_combining_dispatch_with_its_pool() {
    let c = Arc::new(Counts::default());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let made = Arc::clone(&c);
        let (pool, scheduler) =
            Pool::<Pay, Resp>::builder(2).spawn_tokio_combining_with(move |pool, dispatch| {
                let job = pool.job(dispatch);
                for member in job.members() {
                    if let Some(pay) = member.payload() {
                        let _ = member.respond(Resp::make(&made, *pay.v + 1));
                    }
                }
            });
        let ask = |v: u64| pool.submit(Submission::new(Profile::write(), Pay::new(&c, v)));
        for v in 0..4 {
            let Outcome::Done(response) = ask(v).await else {
                panic!("responded to")
            };
            assert_eq!(response.value(), v + 1);
        }
        // Responded to inside `submit`, and never read.
        drop(ask(8));
        // And forgotten: its response stays in its cell, and goes with the pool.
        mem::forget(ask(9));
        scheduler.stop();
        scheduler.join().await.unwrap();
        assert_eq!(
            c.resp_dropped.load(SeqCst) + 1,
            c.resp_made.load(SeqCst),
            "all but the forgotten ticket's"
        );
        assert!(Arc::strong_count(&c) > 1, "the pool keeps its dispatch");
        drop(pool);
    });
    assert_eq!(c.pay_dropped.load(SeqCst), c.pay_made.load(SeqCst));
    assert_eq!(c.resp_dropped.load(SeqCst), c.resp_made.load(SeqCst));
    assert_eq!(Arc::strong_count(&c), 1, "the dispatch went with its pool");
}

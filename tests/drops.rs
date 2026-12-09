//! Every payload and response the pool is handed is dropped exactly once: across unshared
//! requests, ones left with no response, keyed followers, an explicit follow, a cancellation, and
//! a ticket that is forgotten (its cells must go with the pool), for a plain response, an
//! over-aligned response, and ZSTs. Meant for Miri, which also checks alignment of the in-place
//! references and leaks.
use std::{
    mem,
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
    Outcome,
    Policy,
    Pool,
    Submission,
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

//! From the l3-layout review: every payload and answer the pool is handed is dropped exactly once, across solo,
//! unanswered, keyed riders, an explicit ride, a cancellation, and a ticket that is forgotten
//! (its cells must go with the pool), for a plain answer, an over-aligned answer, and ZSTs.
//! Meant for Miri, which also checks alignment of the in-place references and leaks.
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
    ans_made: AtomicUsize,
    ans_dropped: AtomicUsize,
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

trait MakeAns: Sized + Send + Sync + 'static {
    fn make(c: &Arc<Counts>, v: u64) -> Self;
    fn value(&self) -> u64;
}

struct Ans {
    c: Arc<Counts>,
    v: Box<u64>,
}
impl MakeAns for Ans {
    fn make(c: &Arc<Counts>, v: u64) -> Self {
        c.ans_made.fetch_add(1, SeqCst);
        Ans {
            c: Arc::clone(c),
            v: Box::new(v),
        }
    }
    fn value(&self) -> u64 {
        *self.v
    }
}
impl Drop for Ans {
    fn drop(&mut self) {
        self.c.ans_dropped.fetch_add(1, SeqCst);
    }
}

#[repr(align(256))]
struct OverAns {
    c: Arc<Counts>,
    v: Box<u64>,
}
impl MakeAns for OverAns {
    fn make(c: &Arc<Counts>, v: u64) -> Self {
        c.ans_made.fetch_add(1, SeqCst);
        OverAns {
            c: Arc::clone(c),
            v: Box::new(v),
        }
    }
    fn value(&self) -> u64 {
        *self.v
    }
}
impl Drop for OverAns {
    fn drop(&mut self) {
        self.c.ans_dropped.fetch_add(1, SeqCst);
    }
}

fn poll_now<'a, A: MakeAns>(t: &mut gateline::Ticket<'a, Pay, A>) -> Outcome<'a, Pay, A> {
    let mut cx = Context::from_waker(Waker::noop());
    match t.poll(&mut cx) {
        Poll::Ready(o) => o,
        Poll::Pending => panic!("still pending"),
    }
}

fn scenario<A: MakeAns>() {
    let c = Arc::new(Counts::default());
    {
        let (pool, mut scheduler) = Pool::<Pay, A>::new(2, 16, Policy::for_slots(2));
        let now = Instant::now();
        let mut a = pool
            .submit(Submission::new(Profile::write(), Pay::new(&c, 1)))
            .unwrap();
        let mut b = pool
            .submit(Submission::new(Profile::write(), Pay::new(&c, 2)))
            .unwrap();
        let mut lead = pool
            .submit(Submission::new(Profile::read(), Pay::new(&c, 3)).keyed(7))
            .unwrap();
        let mut rider = pool
            .submit(Submission::new(Profile::read(), Pay::new(&c, 4)).keyed(7))
            .unwrap();
        let cancelled = pool
            .submit(Submission::new(Profile::write(), Pay::new(&c, 5)))
            .unwrap();
        let forgotten = pool
            .submit(Submission::new(Profile::write(), Pay::new(&c, 6)))
            .unwrap();
        let mut explicit = pool.ride(&a).unwrap();
        drop(cancelled);
        let (b_index, forgotten_index) = (b.index(), forgotten.index());
        let mut ran = 0;
        for _ in 0..16 {
            let mut deps = Vec::new();
            scheduler.pass(now, &mut |d| deps.push(d));
            for d in deps {
                for m in pool.members(&d) {
                    if m != d.leader || m == forgotten_index {
                        continue; // riders' and the forgotten one's payloads stay in their cells
                    }
                    let p = pool.payload(m).expect("the leader's payload");
                    if m != b_index {
                        let v = *p.v + 100;
                        assert!(pool.answer(m, A::make(&c, v)).is_ok());
                    }
                    drop(p);
                }
                pool.complete(&d);
                ran += 1;
            }
            if ran >= 4 && pool.ledger().busy() == 0 && scheduler.waiting() == 0 {
                // one more pass to retire and finish
                scheduler.pass(now, &mut |_| panic!("nothing left to depart"));
                break;
            }
        }
        assert_eq!(ran, 4, "a, b, the keyed pair, and the forgotten one");
        let Outcome::Done(ans_a) = poll_now(&mut a) else {
            panic!("a answered")
        };
        assert_eq!(ans_a.value(), 101);
        let Outcome::Done(ans_x) = poll_now(&mut explicit) else {
            panic!("the ride reads a")
        };
        assert!(std::ptr::eq(&*ans_a, &*ans_x), "read in place");
        assert!(matches!(poll_now(&mut b), Outcome::Unanswered));
        let Outcome::Done(ans_l) = poll_now(&mut lead) else {
            panic!("lead answered")
        };
        let Outcome::Done(ans_r) = poll_now(&mut rider) else {
            panic!("rider answered")
        };
        assert!(std::ptr::eq(&*ans_l, &*ans_r));
        assert_eq!(ans_r.value(), 103);
        let ans_l2 = ans_l.clone();
        drop(lead);
        drop(ans_l);
        drop(a);
        drop(ans_x);
        drop(rider);
        assert_eq!(ans_l2.value(), 103);
        assert_eq!(ans_a.value(), 101);
        drop(ans_r);
        drop(ans_l2);
        drop(explicit);
        drop(ans_a);
        drop(b);
        mem::forget(forgotten);
        // Everything but the forgotten request's payload is gone by now.
        assert_eq!(c.pay_made.load(SeqCst), 6);
        assert_eq!(c.pay_dropped.load(SeqCst), 5, "all but the forgotten one's");
        assert_eq!(c.ans_made.load(SeqCst), 2);
        assert_eq!(c.ans_dropped.load(SeqCst), 2);
        drop(scheduler);
        drop(pool);
    }
    assert_eq!(
        c.pay_dropped.load(SeqCst),
        c.pay_made.load(SeqCst),
        "payloads"
    );
    assert_eq!(
        c.ans_dropped.load(SeqCst),
        c.ans_made.load(SeqCst),
        "answers"
    );
    assert_eq!(Arc::strong_count(&c), 1);
}

#[test]
fn review_drops_plain_answer() {
    scenario::<Ans>();
}

#[test]
fn review_drops_over_aligned_answer() {
    scenario::<OverAns>();
}

static ZP: AtomicUsize = AtomicUsize::new(0);
struct ZPay;
impl Drop for ZPay {
    fn drop(&mut self) {
        ZP.fetch_add(1, SeqCst);
    }
}

#[test]
fn review_drops_zst() {
    {
        let (pool, mut scheduler) = Pool::<ZPay, ()>::new(1, 4, Policy::for_slots(1));
        let now = Instant::now();
        let mut t = pool
            .submit(Submission::new(Profile::write(), ZPay))
            .unwrap();
        let left = pool
            .submit(Submission::new(Profile::write(), ZPay))
            .unwrap();
        mem::forget(left);
        let mut deps = Vec::new();
        scheduler.pass(now, &mut |d| deps.push(d));
        assert_eq!(deps.len(), 1);
        for d in deps {
            for m in pool.members(&d) {
                drop(pool.payload(m));
                assert!(pool.answer(m, ()).is_ok());
            }
            pool.complete(&d);
        }
        scheduler.pass(now, &mut |d| pool.complete(&d));
        scheduler.pass(now, &mut |_| {});
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Outcome::Done(answer)) = t.poll(&mut cx) else {
            panic!("done")
        };
        let () = *answer;
        drop(answer);
        drop(t);
    }
    assert_eq!(ZP.load(SeqCst), 2);
}

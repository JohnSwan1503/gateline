//! Review probe: Send/Sync of every public generic type over a matrix of payload and answer
//! types, printed as a table, and checked against the original crate's. Uses the
//! inherent-const-over-trait-const trick, which resolves at compile time per concrete type.
//! From the l3-layout review.
use std::{
    cell::Cell,
    marker::PhantomData,
    rc::Rc,
    sync::MutexGuard,
};

use gateline::{
    Answer,
    Departure,
    Outcome,
    Pool,
    Scheduler,
    Ticket,
    internals::Shared,
};

trait NotSend {
    const SEND: bool = false;
}
#[allow(dead_code)]
trait NotSync {
    const SYNC: bool = false;
}
struct W<T: ?Sized>(PhantomData<T>);
impl<T: ?Sized> NotSend for W<T> {}
impl<T: ?Sized> NotSync for W<T> {}
#[allow(dead_code)]
impl<T: ?Sized + Send> W<T> {
    const SEND: bool = true;
}
#[allow(dead_code)]
struct V<T: ?Sized>(PhantomData<T>);
trait NotSyncV {
    const SYNC: bool = false;
}
impl<T: ?Sized> NotSyncV for V<T> {}
#[allow(dead_code)]
impl<T: ?Sized + Sync> V<T> {
    const SYNC: bool = true;
}

macro_rules! row {
    ($out:ident, $name:expr, $t:ty) => {
        $out.push(format!(
            "{:<48} send={} sync={}",
            $name,
            <W<$t>>::SEND,
            <V<$t>>::SYNC
        ));
    };
}

macro_rules! matrix {
    ($out:ident, $p:ty, $a:ty, $label:expr) => {
        row!($out, format!("Pool<{}>", $label), Pool<$p, $a>);
        row!($out, format!("Ticket<{}>", $label), Ticket<'static, $p, $a>);
        row!($out, format!("Answer<{}>", $label), Answer<'static, $p, $a>);
        row!($out, format!("Outcome<{}>", $label), Outcome<'static, $p, $a>);
        row!($out, format!("Scheduler<{}>", $label), Scheduler<$p, $a>);
        row!($out, format!("Shared<{}>", $label), Shared<$p, $a>);
    };
}

#[test]
fn review_auto_traits_table() {
    let mut out = Vec::new();
    row!(out, "Departure", Departure);
    matrix!(out, u64, u64, "u64,u64");
    matrix!(out, Cell<u8>, u64, "Cell,u64");
    matrix!(out, Rc<u8>, u64, "Rc,u64");
    matrix!(out, MutexGuard<'static, u8>, u64, "MutexGuard,u64");
    matrix!(out, u64, Cell<u8>, "u64,Cell");
    matrix!(out, u64, Rc<u8>, "u64,Rc");
    matrix!(out, u64, MutexGuard<'static, u8>, "u64,MutexGuard");
    matrix!(out, String, String, "String,String");
    let table = out.join("\n");
    println!("REVIEW-AUTO-TRAITS-BEGIN\n{table}\nREVIEW-AUTO-TRAITS-END");
    // The original crate's table, captured by the l3 review: the record layout, and the
    // answer's value as a pointer with `Send` and `Sync` written out, change none of it.
    assert_eq!(table, BASELINE.trim_end(), "auto traits moved");
    // Sanity: the trick distinguishes.
    const { assert!(<W<u64>>::SEND && <V<u64>>::SYNC) };
    const { assert!(!<W<Rc<u8>>>::SEND && !<V<Cell<u8>>>::SYNC) };
}

const BASELINE: &str = "\
Departure                                        send=true sync=true\n\
Pool<u64,u64>                                    send=true sync=true\n\
Ticket<u64,u64>                                  send=true sync=true\n\
Answer<u64,u64>                                  send=true sync=true\n\
Outcome<u64,u64>                                 send=true sync=true\n\
Scheduler<u64,u64>                               send=true sync=true\n\
Shared<u64,u64>                                  send=true sync=true\n\
Pool<Cell,u64>                                   send=true sync=true\n\
Ticket<Cell,u64>                                 send=true sync=true\n\
Answer<Cell,u64>                                 send=true sync=true\n\
Outcome<Cell,u64>                                send=true sync=true\n\
Scheduler<Cell,u64>                              send=true sync=true\n\
Shared<Cell,u64>                                 send=true sync=true\n\
Pool<Rc,u64>                                     send=false sync=false\n\
Ticket<Rc,u64>                                   send=false sync=false\n\
Answer<Rc,u64>                                   send=false sync=false\n\
Outcome<Rc,u64>                                  send=false sync=false\n\
Scheduler<Rc,u64>                                send=false sync=false\n\
Shared<Rc,u64>                                   send=false sync=false\n\
Pool<MutexGuard,u64>                             send=false sync=false\n\
Ticket<MutexGuard,u64>                           send=false sync=false\n\
Answer<MutexGuard,u64>                           send=false sync=false\n\
Outcome<MutexGuard,u64>                          send=false sync=false\n\
Scheduler<MutexGuard,u64>                        send=false sync=false\n\
Shared<MutexGuard,u64>                           send=false sync=false\n\
Pool<u64,Cell>                                   send=true sync=true\n\
Ticket<u64,Cell>                                 send=true sync=true\n\
Answer<u64,Cell>                                 send=false sync=false\n\
Outcome<u64,Cell>                                send=false sync=false\n\
Scheduler<u64,Cell>                              send=true sync=true\n\
Shared<u64,Cell>                                 send=true sync=true\n\
Pool<u64,Rc>                                     send=false sync=false\n\
Ticket<u64,Rc>                                   send=false sync=false\n\
Answer<u64,Rc>                                   send=false sync=false\n\
Outcome<u64,Rc>                                  send=false sync=false\n\
Scheduler<u64,Rc>                                send=false sync=false\n\
Shared<u64,Rc>                                   send=false sync=false\n\
Pool<u64,MutexGuard>                             send=false sync=false\n\
Ticket<u64,MutexGuard>                           send=false sync=false\n\
Answer<u64,MutexGuard>                           send=false sync=false\n\
Outcome<u64,MutexGuard>                          send=false sync=false\n\
Scheduler<u64,MutexGuard>                        send=false sync=false\n\
Shared<u64,MutexGuard>                           send=false sync=false\n\
Pool<String,String>                              send=true sync=true\n\
Ticket<String,String>                            send=true sync=true\n\
Answer<String,String>                            send=true sync=true\n\
Outcome<String,String>                           send=true sync=true\n\
Scheduler<String,String>                         send=true sync=true\n\
Shared<String,String>                            send=true sync=true\n\
";

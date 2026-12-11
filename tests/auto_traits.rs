//! `Send` and `Sync` of every public generic type, over a matrix of payload and response types,
//! printed as a table and pinned: a change to a field's type that moves an auto trait fails
//! here. Uses the inherent-const-over-trait-const trick, which resolves at compile time per
//! concrete type.
use std::{
    cell::Cell,
    marker::PhantomData,
    rc::Rc,
    sync::MutexGuard,
};

use gateline::{
    Dispatch,
    DynamicBatch,
    DynamicBuilder,
    DynamicMember,
    DynamicPool,
    Erased,
    Outcome,
    OwnedAcquire,
    OwnedPermit,
    Pool,
    PoolMetrics,
    Response,
    Scheduler,
    Ticket,
    WorkError,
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
    ($out:ident, $req:ty, $res:ty, $label:expr) => {
        row!($out, format!("Pool<{}>", $label), Pool<$req, $res>);
        row!($out, format!("Ticket<{}>", $label), Ticket<'static, $req, $res>);
        row!($out, format!("Response<{}>", $label), Response<'static, $req, $res>);
        row!($out, format!("Outcome<{}>", $label), Outcome<'static, $req, $res>);
        row!($out, format!("Scheduler<{}>", $label), Scheduler<$req, $res>);
        row!($out, format!("Shared<{}>", $label), Shared<$req, $res>);
        row!($out, format!("OwnedAcquire<{}>", $label), OwnedAcquire<$req, $res>);
        row!($out, format!("OwnedPermit<{}>", $label), OwnedPermit<$req, $res>);
    };
}

#[test]
fn auto_traits_table() {
    let mut out = Vec::new();
    row!(out, "Dispatch", Dispatch);
    matrix!(out, u64, u64, "u64,u64");
    matrix!(out, Cell<u8>, u64, "Cell,u64");
    matrix!(out, Rc<u8>, u64, "Rc,u64");
    matrix!(out, MutexGuard<'static, u8>, u64, "MutexGuard,u64");
    matrix!(out, u64, Cell<u8>, "u64,Cell");
    matrix!(out, u64, Rc<u8>, "u64,Rc");
    matrix!(out, u64, MutexGuard<'static, u8>, "u64,MutexGuard");
    matrix!(out, String, String, "String,String");
    row!(out, "WorkError<u64>", WorkError<u64>);
    row!(out, "WorkError<Rc>", WorkError<Rc<u8>>);
    // A pool that erases its types takes only what is `Send` and `Sync`, so it is both
    // whatever it carries; and what its batch's leader holds names types it never stores.
    row!(out, "Erased", Erased);
    row!(out, "DynamicPool", DynamicPool);
    row!(out, "DynamicBuilder", DynamicBuilder);
    row!(out, "PoolMetrics", PoolMetrics);
    row!(
        out,
        "DynamicBatch<u64,Rc>",
        DynamicBatch<'static, u64, Rc<u8>>
    );
    row!(
        out,
        "DynamicMember<u64,Rc>",
        DynamicMember<'static, u64, Rc<u8>>
    );
    let table = out.join("\n");
    println!("{table}");
    // What each type's fields make it, by intent: the record layout, and the response's value as
    // a pointer with `Send` and `Sync` written out, must change none of it.
    assert_eq!(table, BASELINE.trim_end(), "auto traits moved");
    // Sanity: the trick distinguishes.
    const { assert!(<W<u64>>::SEND && <V<u64>>::SYNC) };
    const { assert!(!<W<Rc<u8>>>::SEND && !<V<Cell<u8>>>::SYNC) };
}

const BASELINE: &str = "\
Dispatch                                         send=true sync=true\n\
Pool<u64,u64>                                    send=true sync=true\n\
Ticket<u64,u64>                                  send=true sync=true\n\
Response<u64,u64>                                send=true sync=true\n\
Outcome<u64,u64>                                 send=true sync=true\n\
Scheduler<u64,u64>                               send=true sync=true\n\
Shared<u64,u64>                                  send=true sync=true\n\
OwnedAcquire<u64,u64>                            send=true sync=true\n\
OwnedPermit<u64,u64>                             send=true sync=true\n\
Pool<Cell,u64>                                   send=true sync=true\n\
Ticket<Cell,u64>                                 send=true sync=true\n\
Response<Cell,u64>                               send=true sync=true\n\
Outcome<Cell,u64>                                send=true sync=true\n\
Scheduler<Cell,u64>                              send=true sync=true\n\
Shared<Cell,u64>                                 send=true sync=true\n\
OwnedAcquire<Cell,u64>                           send=true sync=true\n\
OwnedPermit<Cell,u64>                            send=true sync=true\n\
Pool<Rc,u64>                                     send=false sync=false\n\
Ticket<Rc,u64>                                   send=false sync=false\n\
Response<Rc,u64>                                 send=false sync=false\n\
Outcome<Rc,u64>                                  send=false sync=false\n\
Scheduler<Rc,u64>                                send=false sync=false\n\
Shared<Rc,u64>                                   send=false sync=false\n\
OwnedAcquire<Rc,u64>                             send=false sync=false\n\
OwnedPermit<Rc,u64>                              send=false sync=false\n\
Pool<MutexGuard,u64>                             send=false sync=false\n\
Ticket<MutexGuard,u64>                           send=false sync=false\n\
Response<MutexGuard,u64>                         send=false sync=false\n\
Outcome<MutexGuard,u64>                          send=false sync=false\n\
Scheduler<MutexGuard,u64>                        send=false sync=false\n\
Shared<MutexGuard,u64>                           send=false sync=false\n\
OwnedAcquire<MutexGuard,u64>                     send=false sync=false\n\
OwnedPermit<MutexGuard,u64>                      send=false sync=false\n\
Pool<u64,Cell>                                   send=true sync=true\n\
Ticket<u64,Cell>                                 send=true sync=true\n\
Response<u64,Cell>                               send=false sync=false\n\
Outcome<u64,Cell>                                send=false sync=false\n\
Scheduler<u64,Cell>                              send=true sync=true\n\
Shared<u64,Cell>                                 send=true sync=true\n\
OwnedAcquire<u64,Cell>                           send=true sync=true\n\
OwnedPermit<u64,Cell>                            send=true sync=true\n\
Pool<u64,Rc>                                     send=false sync=false\n\
Ticket<u64,Rc>                                   send=false sync=false\n\
Response<u64,Rc>                                 send=false sync=false\n\
Outcome<u64,Rc>                                  send=false sync=false\n\
Scheduler<u64,Rc>                                send=false sync=false\n\
Shared<u64,Rc>                                   send=false sync=false\n\
OwnedAcquire<u64,Rc>                             send=false sync=false\n\
OwnedPermit<u64,Rc>                              send=false sync=false\n\
Pool<u64,MutexGuard>                             send=false sync=false\n\
Ticket<u64,MutexGuard>                           send=false sync=false\n\
Response<u64,MutexGuard>                         send=false sync=false\n\
Outcome<u64,MutexGuard>                          send=false sync=false\n\
Scheduler<u64,MutexGuard>                        send=false sync=false\n\
Shared<u64,MutexGuard>                           send=false sync=false\n\
OwnedAcquire<u64,MutexGuard>                     send=false sync=false\n\
OwnedPermit<u64,MutexGuard>                      send=false sync=false\n\
Pool<String,String>                              send=true sync=true\n\
Ticket<String,String>                            send=true sync=true\n\
Response<String,String>                          send=true sync=true\n\
Outcome<String,String>                           send=true sync=true\n\
Scheduler<String,String>                         send=true sync=true\n\
Shared<String,String>                            send=true sync=true\n\
OwnedAcquire<String,String>                      send=true sync=true\n\
OwnedPermit<String,String>                       send=true sync=true\n\
WorkError<u64>                                   send=true sync=true\n\
WorkError<Rc>                                    send=false sync=false\n\
Erased                                           send=true sync=true\n\
DynamicPool                                      send=true sync=true\n\
DynamicBuilder                                   send=true sync=true\n\
PoolMetrics                                      send=true sync=true\n\
DynamicBatch<u64,Rc>                             send=true sync=true\n\
DynamicMember<u64,Rc>                            send=true sync=true\n\
";

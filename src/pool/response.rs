//! What a ticket resolves to, and the response its caller reads in place.

use core::{
    fmt,
    marker::PhantomData,
    mem::ManuallyDrop,
    ops::Deref,
    ptr::NonNull,
};

use super::{
    error::Error,
    finish::{
        leave,
        release,
    },
    shared::Shared,
};

/// What a ticket resolves to.
pub enum Outcome<'a, Req, Res> {
    /// The group ran, and this is the response, read in place.
    Done(Response<'a, Req, Res>),
    /// The group ran, and the runner gave no response for this request.
    NoResponse,
    /// Rejected before any group: by the scheduler, or as it was submitted, if the pool was
    /// shedding work of its priority ([`Pool::shed_below`]). Then the pool never took it, and
    /// its payload was dropped there.
    ///
    /// [`Pool::shed_below`]: crate::Pool::shed_below
    Rejected,
    /// The pool is closed, since its [`Scheduler`] has gone: the request waited for a group
    /// as it went, or was submitted after. [`Error::Closed`], for a ticket.
    ///
    /// [`Scheduler`]: crate::Scheduler
    Closed,
    /// The pool had no room for another request in flight, and never took this one: its
    /// payload was dropped as it was submitted. Said by the ticket's first poll.
    Full,
}

impl<Req, Res> Outcome<'_, Req, Res> {
    /// What a request the pool refused resolves to: [`Outcome::Closed`] of a pool whose
    /// scheduler has gone, and [`Outcome::Rejected`] of any other; see [`Shared::refusal`].
    #[cold]
    pub(crate) fn refused(shared: &Shared<Req, Res>) -> Self {
        match shared.refusal() {
            Error::Closed => Outcome::Closed,
            _ => Outcome::Rejected,
        }
    }
}

impl<'a, Req, Res> Clone for Outcome<'a, Req, Res> {
    /// One more reader, if there is a response; no `Res: Clone` needed.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    fn clone(&self) -> Outcome<'a, Req, Res> {
        match self {
            Outcome::Done(response) => Outcome::Done(response.clone()),
            Outcome::NoResponse => Outcome::NoResponse,
            Outcome::Rejected => Outcome::Rejected,
            Outcome::Closed => Outcome::Closed,
            Outcome::Full => Outcome::Full,
        }
    }
}

// Written out rather than derived: a derive would ask the same of `Req`, which no outcome holds.
impl<Req, Res: fmt::Debug> fmt::Debug for Outcome<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Outcome::Done(response) => f.debug_tuple("Done").field(response).finish(),
            Outcome::NoResponse => f.write_str("NoResponse"),
            Outcome::Rejected => f.write_str("Rejected"),
            Outcome::Closed => f.write_str("Closed"),
            Outcome::Full => f.write_str("Full"),
        }
    }
}

impl<Req, Res: PartialEq> PartialEq for Outcome<'_, Req, Res> {
    fn eq(&self, other: &Outcome<'_, Req, Res>) -> bool {
        match (self, other) {
            (Outcome::Done(a), Outcome::Done(b)) => a == b,
            (Outcome::NoResponse, Outcome::NoResponse) => true,
            (Outcome::Rejected, Outcome::Rejected) => true,
            (Outcome::Closed, Outcome::Closed) => true,
            (Outcome::Full, Outcome::Full) => true,
            _ => false,
        }
    }
}

impl<Req, Res: Eq> Eq for Outcome<'_, Req, Res> {}

/// A runner's response, read in place. It is a reader of the cell it points into, counted on
/// the request, so the cell stays full while it lives: `Deref` is free, [`Clone`] is one
/// `fetch_add`, and dropping it is one load if it is the last reader of the finished request
/// and one `fetch_sub` otherwise, after which whoever was last out drops the value, and the
/// payload no runner took, and frees the index. [`try_unwrap`] takes the value out when nobody
/// else reads it.
///
/// [`try_unwrap`]: Response::try_unwrap
pub struct Response<'a, Req, Res> {
    /// The value, in its cell. A pointer rather than a reference, so that no reference into the
    /// cell is an argument of a call that frees it, as `try_unwrap` does.
    pub(super) value: NonNull<Res>,
    pub(super) shared: &'a Shared<Req, Res>,
    /// The request whose cell holds the value, and this response's claim: the ticket's own, or
    /// its leader's.
    pub(super) index: u16,
    pub(super) _value: PhantomData<&'a Res>,
}

// SAFETY: a response is a shared reference to the value, held as a pointer, and one to what
// every party shares. `Deref` hands out nothing more.
unsafe impl<'a, Req, Res> Send for Response<'a, Req, Res>
where
    &'a Res: Send,
    &'a Shared<Req, Res>: Send,
{
}

// SAFETY: as for `Send`.
unsafe impl<'a, Req, Res> Sync for Response<'a, Req, Res>
where
    &'a Res: Sync,
    &'a Shared<Req, Res>: Sync,
{
}

impl<'a, Req, Res> Response<'a, Req, Res> {
    /// The response in the cell of the finished request at `index`, which the caller has
    /// read as full: read on the strength of a claim on that cell which the caller hands
    /// over to it, so that no reader is counted in and none out. No load.
    ///
    /// ## Safety
    ///
    /// The caller holds one claim on the cell at `index`, of a finished request, has read
    /// that cell as full since it held the claim, and gives the claim up to the response
    /// returned: it leaves that cell no more on its own account.
    #[inline]
    pub(crate) unsafe fn claimed(shared: &'a Shared<Req, Res>, index: u16) -> Self
    where
        Res: Sync,
    {
        // SAFETY: full, by the caller's word, and its claim keeps the cell so and untaken;
        // the response holds that claim from here.
        let value = unsafe { shared.requests.response(index).full() };
        Response {
            value: NonNull::from(value),
            shared,
            index,
            _value: PhantomData,
        }
    }
}

impl<Req, Res> Response<'_, Req, Res> {
    /// The response by value, if this is the one reader left of a finished request: one load,
    /// then one take and one release. Otherwise the response comes back as it was. A ticket
    /// that still lives is a reader too; awaiting it consumes it.
    pub fn try_unwrap(self) -> Result<Res, Self> {
        // Out of `self` first: the release below frees the index, and the next claimer's runner
        // may fill the cell before this returns, so nothing may be borrowed from the cell here.
        // The value is a pointer for the same reason: a reference in a by-value argument is
        // protected for the whole call, this one's or a caller's that moved the response.
        let this = ManuallyDrop::new(self);
        let (shared, index) = (this.shared, this.index);
        if !shared.requests.get(index).readers().load().last_out() {
            return Err(ManuallyDrop::into_inner(this));
        }
        // The one claim is ours, so nobody can add, and the request is finished, so nothing
        // more goes in: the cell is ours to take.
        let value = shared
            .requests
            .response(index)
            .take()
            .expect("full: this response read it");
        // Last out with no write, as `AtomicReaders::leave_frees` is.
        release(shared, index);
        Ok(value)
    }
}

impl<Req, Res> Deref for Response<'_, Req, Res> {
    type Target = Res;

    #[inline]
    fn deref(&self) -> &Res {
        // SAFETY: the response's claim keeps the cell full and untaken while the response lives,
        // and the borrow ends with the response's.
        unsafe { self.value.as_ref() }
    }
}

impl<'a, Req, Res> Clone for Response<'a, Req, Res> {
    /// One more reader. One `fetch_add`, on the strength of this one's claim.
    ///
    /// ## Panics
    ///
    /// Panics if the response has 2^30 readers already: responses handed out and not dropped,
    /// tickets and followers.
    fn clone(&self) -> Response<'a, Req, Res> {
        self.shared.requests.get(self.index).readers().add();
        Response { ..*self }
    }
}

impl<Req, Res> Drop for Response<'_, Req, Res> {
    /// One reader out. If it was the last out of the finished request, the value is dropped
    /// and the index freed.
    fn drop(&mut self) {
        leave(self.shared, self.index);
    }
}

impl<Req, Res: fmt::Debug> fmt::Debug for Response<'_, Req, Res> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl<Req, Res: PartialEq> PartialEq for Response<'_, Req, Res> {
    fn eq(&self, other: &Response<'_, Req, Res>) -> bool {
        **self == **other
    }
}

impl<Req, Res: Eq> Eq for Response<'_, Req, Res> {}

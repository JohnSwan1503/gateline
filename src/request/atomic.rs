use core::{
    fmt,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
};

use crate::{
    profile::{
        Priority,
        priority_bits,
    },
    request::{
        History,
        Request,
        Role,
        attachment_field,
        history_field,
        profile_field,
    },
};

/// A request that can change while others read it. Every field moves by one instruction, and
/// every word ever stored is a valid request.
///
/// The profile field only rises in priority: [`promote`] is one `fetch_or`. The history field only
/// records: [`cancel`] is one `fetch_or`. The attachment is written once, by [`attach`], which is
/// one compare-and-swap against the word the scheduler decided from, and cleared at most once, by
/// [`detach`], which is one `fetch_and`. All of these commute or fail cleanly, and because every
/// field moves a bounded number of times a loop over the word retries a bounded number of times.
/// Finishing is not a move of this word: it is one `fetch_or` on the
/// [reader word](crate::readers::AtomicReaders).
///
/// [`promote`]: AtomicRequest::promote
/// [`cancel`]: AtomicRequest::cancel
/// [`attach`]: AtomicRequest::attach
/// [`detach`]: AtomicRequest::detach
pub struct AtomicRequest(AtomicU64);

impl AtomicRequest {
    pub const fn new(request: Request) -> AtomicRequest {
        AtomicRequest(AtomicU64::new(request.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Request {
        Self::decode(self.0.load(Ordering::Acquire))
    }

    /// Start over as `request`. For the slab's claimer only, before the index is published:
    /// nothing else may be looking. One store.
    #[inline]
    pub fn reset(&self, request: Request) {
        self.0.store(request.to_bits(), Ordering::Release);
    }
}

// Profile field
impl AtomicRequest {
    /// Raise priority to at least `priority`. One `fetch_or`; never lowers. Returns the request
    /// as it was.
    #[inline]
    pub fn promote(&self, priority: Priority) -> Request {
        Self::decode(
            self.0
                .fetch_or(profile_field(priority_bits(priority)), Ordering::AcqRel),
        )
    }
}

// History field
impl AtomicRequest {
    /// Nobody wants the response any more. One `fetch_or`.
    ///
    /// Returns the request as it was: with no attachment, the scheduler will reject it, if it
    /// has not already; with one, the group runs regardless.
    #[inline]
    pub fn cancel(&self) -> Request {
        Self::decode(
            self.0
                .fetch_or(history_field(History::Cancelled), Ordering::AcqRel),
        )
    }
}

// Attachment field
impl AtomicRequest {
    /// Attach the request to `group` as `role`, if it is still exactly `waiting`. One
    /// compare-and-swap.
    ///
    /// `waiting` is the word the decision was made from. `Ok` carries it; `Err` carries what
    /// was found instead, to decide from again. Whatever moved it in between, a promotion, a
    /// cancellation or another attachment, is in that word.
    ///
    /// ## Panics
    ///
    /// Panics unless `waiting` is waiting and `role` is in a group; see [`Request::attached`].
    #[inline]
    pub fn attach(&self, waiting: Request, role: Role, group: u16) -> Result<Request, Request> {
        self.compare_exchange(waiting, waiting.attached(role, group))
    }

    /// Take the request off its group. One `fetch_and` that clears the role and the group
    /// together. Returns the request as it was.
    ///
    /// For the scheduler, when a group is abandoned before it starts: the request sits
    /// nowhere again, and the finish that follows reads as a rejection rather than as done.
    /// Nothing else moves the attachment field, so this commutes with every other operation.
    #[inline]
    pub fn detach(&self) -> Request {
        Self::decode(self.0.fetch_and(!attachment_field(), Ordering::AcqRel))
    }
}

// Whole word
impl AtomicRequest {
    /// Store `new` if the request is still `current`. One compare-and-swap.
    #[inline]
    pub fn compare_exchange(&self, current: Request, new: Request) -> Result<Request, Request> {
        self.0
            .compare_exchange(
                current.to_bits(),
                new.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(Self::decode)
            .map_err(Self::decode)
    }

    fn decode(bits: u64) -> Request {
        // SAFETY: the word was written by `new` or `reset` from a `Request`, then only ever had
        // priority bits or the cancelled bit OR'd in, the role and group cleared together, or a
        // whole `Request` swapped in. The profile field stays a profile, since priority is a
        // thermometer code and no sharing needs it; the history field is closed under OR, and the
        // attachment is only ever swapped in whole or cleared whole, and no role with group zero
        // is a request.
        unsafe { Request::from_bits_unchecked(bits) }
    }
}

impl fmt::Debug for AtomicRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Self::decode(self.0.load(Ordering::Relaxed)), f)
    }
}

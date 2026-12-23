//! The half of a request that does not move: what the caller submitted, written once before
//! the index is published and read by the scheduler after, beside the
//! [`AtomicRequest`] word that does move, and the [`AtomicReaders`] word that says who still
//! reads its response.

use core::{
    hash::{
        BuildHasher,
        Hash,
    },
    sync::atomic::{
        AtomicU16,
        AtomicU64,
        Ordering,
    },
    task::Waker,
};
use std::{
    hash::RandomState,
    sync::OnceLock,
};

use crate::{
    acquire::AtomicGrant,
    profile::{
        Priority,
        Profile,
    },
    readers::{
        AtomicReaders,
        Readers,
    },
    request::{
        AtomicRequest,
        Request,
        State,
    },
    sync,
    waker::UniqueWaker,
};

/// What a caller asks for, and what it hands the runner to do it with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Submission<Req> {
    /// How the work behaves.
    pub profile: Profile,
    /// What it may share a group with. For coalescing, the same key is the same work; for
    /// batching, the same key is the same group. Zero means nothing, and shares nothing.
    pub key: u64,
    /// How heavy it is, in whatever unit the caller counts in: what it adds to the weight in
    /// flight while its group holds a slot, which the policy's weight limits are read against,
    /// and to the weight of a batch it joins. A follower adds nothing: it reads its leader's
    /// response and no work is done for it.
    pub weight: u16,
    /// The most members this caller will share a group with, itself included. A group's cap is
    /// the least any member asked for.
    pub max_batch_size: u16,
    /// The most a group this caller is batched into may weigh, itself included. A group's cap is
    /// the least any member asked for.
    pub max_batch_weight: u16,
    /// What the runner takes, by the request's index, to perform the work.
    pub payload: Req,
}

impl<Req> Submission<Req> {
    /// `profile` carrying `payload`, keyed to nothing, weighing one, sharing with any number
    /// of any weight.
    pub const fn new(profile: Profile, payload: Req) -> Submission<Req> {
        Submission {
            profile,
            key: 0,
            weight: 1,
            max_batch_size: u16::MAX,
            max_batch_weight: u16::MAX,
            payload,
        }
    }

    /// Keyed to `key`: it may share a group with whatever else carries the key, as its
    /// profile's [`Sharing`](crate::profile::Sharing) allows. Zero is no key.
    ///
    /// The key is all the pool knows of what the work is. Two requests whose keys are equal are
    /// the same work to it, whatever they carry: one may share the other's group and read its
    /// response. Keys are compared whole, so two that differ never share. A key that is a number
    /// already, a row's id, is exact. One made by hashing something longer is as distinct as the
    /// hash, and a hash that someone outside can predict lets them aim two requests at one
    /// response; [`with_hashed_key`](Submission::with_hashed_key) hashes under a key of the
    /// process's own.
    // Not `const`: moving the payload out of `self` leaves a remainder whose drop a const fn
    // may not evaluate, since `Req` may have one.
    pub fn with_key(self, key: u64) -> Submission<Req> {
        Submission { key, ..self }
    }

    /// Keyed by `key` itself: [`with_key`](Submission::with_key) with what it hashes to, for a key
    /// that is not a number already, a path, or a tenant and a row.
    ///
    /// The hash is the one a `HashMap` uses, under a key drawn at random once a process. So
    /// equal keys agree anywhere in a process, and not between two, and nobody outside can
    /// choose keys that collide. Two different keys in flight together share a response only
    /// if all sixty-four bits of their hashes agree: once in 2^64 for a pair. Work that cannot
    /// have that is named by a number with no hash between, through
    /// [`with_key`](Submission::with_key).
    ///
    /// ```
    /// use gateline::{
    ///     Submission,
    ///     profile::Profile,
    /// };
    ///
    /// let read = |path: &str| Submission::new(Profile::read(), ()).with_hashed_key(path);
    /// assert_eq!(read("users/7").key, read("users/7").key);
    /// assert_ne!(read("users/7").key, read("users/8").key);
    /// // Never zero, which is no key.
    /// assert_ne!(read("").key, 0);
    /// ```
    pub fn with_hashed_key<K: Hash + ?Sized>(self, key: &K) -> Submission<Req> {
        self.with_key(hashed(key))
    }

    /// The same asked of the pool, carrying `payload` in place of its own: how a pool that
    /// erases its types turns what a caller wrote into what it enters with.
    pub(crate) fn carrying<Other>(self, payload: Other) -> Submission<Other> {
        Submission {
            profile: self.profile,
            key: self.key,
            weight: self.weight,
            max_batch_size: self.max_batch_size,
            max_batch_weight: self.max_batch_weight,
            payload,
        }
    }

    /// What is asked, apart from what it carries; and what it carries.
    pub(crate) fn parted(self) -> (Submission<()>, Req) {
        let Submission {
            profile,
            key,
            weight,
            max_batch_size,
            max_batch_weight,
            payload,
        } = self;
        let asked = Submission {
            profile,
            key,
            weight,
            max_batch_size,
            max_batch_weight,
            payload: (),
        };
        (asked, payload)
    }

    /// Weighing `weight` rather than one.
    pub fn with_weight(self, weight: u16) -> Submission<Req> {
        Submission { weight, ..self }
    }

    /// Batched only into a group of at most `max_batch_size` members, this request among them.
    pub fn with_max_batch_size(self, max_batch_size: u16) -> Submission<Req> {
        Submission {
            max_batch_size,
            ..self
        }
    }

    /// Batched only into a group that weighs at most `max_batch_weight` with this request in it: a
    /// cap on a batch by what it carries, as
    /// [`with_max_batch_size`](Submission::with_max_batch_size) is by how many. The request's own
    /// weight is not held to it: heavier than the cap, it leads a group nothing else is batched
    /// into.
    pub fn with_max_batch_weight(self, max_batch_weight: u16) -> Submission<Req> {
        Submission {
            max_batch_weight,
            ..self
        }
    }
}

impl From<Profile> for Submission<()> {
    /// `profile`, weighing one and keyed to nothing: what
    /// [`Pool::acquire`](crate::Pool::acquire) is told.
    fn from(profile: Profile) -> Submission<()> {
        Submission::new(profile, ())
    }
}

impl From<(Profile, u16)> for Submission<()> {
    /// `profile`, weighing `weight`: what
    /// [`Pool::acquire_weighted`](crate::Pool::acquire_weighted) is told.
    fn from((profile, weight): (Profile, u16)) -> Submission<()> {
        Submission::new(profile, ()).with_weight(weight)
    }
}

impl From<Priority> for Submission<()> {
    /// A brief hold that shares nothing at `priority`, weighing one and keyed to nothing: the
    /// profile named for the priority, [`Profile::interactive`] and its like.
    fn from(priority: Priority) -> Submission<()> {
        Submission::new(Profile::from(priority), ())
    }
}

/// What `key` hashes to under the process's own hasher, the one every
/// [`Submission::with_hashed_key`] goes through, so equal keys agree whichever thread hashes them.
/// Never zero, which is no key.
pub(crate) fn hashed<K: Hash + ?Sized>(key: &K) -> u64 {
    static HASHER: OnceLock<RandomState> = OnceLock::new();
    match HASHER.get_or_init(RandomState::new).hash_one(key) {
        0 => 1,
        hash => hash,
    }
}

/// A request's place in the slab: the word, the submission, whom to wake, who reads its
/// response, whose response it reads, which member follows it in its group, and which claim of the
/// index it is. It heads the request's record, the line it shares with the request's response
/// and payload cells; see `record`.
///
/// The submission fields are written by the claimer before the index is pushed and read by
/// the scheduler after it is popped, and the push and pop order them, so the fields are plain
/// relaxed atomics rather than anything cleverer. An entry can outlive its request, though,
/// and be popped while the index's next claimer is writing them: the generation says whose they
/// are; see [`Node::state_for`]. The leader is written by the scheduler before it finishes
/// the request and read by the ticket after it sees the finish, which the reader word orders
/// the same way. The link to the next member is the scheduler's to write, as members join;
/// see [`Pool::members`](crate::pool::Pool::members) for who reads it, and when.
pub struct Node {
    word: AtomicRequest,
    key: AtomicU64,
    weight: AtomicU16,
    max_batch_size: AtomicU16,
    max_batch_weight: AtomicU16,
    /// Whom to wake when the request is finished or rejected. Kept across the polls of one
    /// claim, so a ticket polled again by the same task registers nothing, and woken in place;
    /// taken out by whoever frees the index. See [`Node::register`].
    waker: UniqueWaker,
    /// Who still reads the response cell, and whether the scheduler is done with the request.
    readers: AtomicReaders,
    /// For a follower, the request whose cell holds its response; zero for anyone else. Set by the
    /// scheduler as it attaches a follower or resolves a follower's target, or by
    /// [`Pool::follow`](crate::pool::Pool::follow) before the index is published, which is how the
    /// scheduler tells a follower from a keyed request. Through `sync`, so loom checks it against
    /// the reader word.
    leader: sync::AtomicU16,
    /// The member that joined the request's group after it, or zero if none has, so a group's
    /// members are a list from its leader with no allocation. Set by the scheduler as the next
    /// member joins, cleared by the claimer. Through `sync`, as the leader is.
    next: sync::AtomicU16,
    /// Which claim of the index this is, moved on by one at each reset. Through `sync`, so
    /// loom checks it against the reader word.
    generation: sync::AtomicU16,
    /// Whether the caller runs the request itself, and the dispatch the scheduler grants it
    /// if so; see [`acquire`](crate::acquire). Written by the claimer at reset, read by the
    /// scheduler as it attaches the request, then the handshake between the two.
    grant: AtomicGrant,
}

impl Node {
    /// An unclaimed node.
    pub fn new() -> Node {
        Node {
            word: AtomicRequest::new(Request::new(Profile::read())),
            key: AtomicU64::new(0),
            weight: AtomicU16::new(0),
            max_batch_size: AtomicU16::new(0),
            max_batch_weight: AtomicU16::new(0),
            waker: UniqueWaker::new(),
            readers: AtomicReaders::new(Readers {
                count: 0,
                finished: false,
            }),
            leader: sync::AtomicU16::new(0),
            next: sync::AtomicU16::new(0),
            generation: sync::AtomicU16::new(0),
            grant: AtomicGrant::new(),
        }
    }

    /// Start over as `submission`, reading `leader`'s cell, or zero for its own, with the ticket
    /// as the one reader. For the slab's claimer, before the index is published. The payload is
    /// not the node's: it travels in its own handoff cell, beside the node in the request's
    /// record. The waker is not touched: whoever freed the index took the last claim's waker
    /// out, unless a finish's wake still held the slot then, and the claimer's first
    /// registration replaces what was left, or keeps it if it wakes the same task.
    ///
    /// The generation moves on first, and the reader word is stored last, with `Release`: the
    /// scheduler may pop an entry of the request before while this runs, and that order is how
    /// [`Node::state_for`] tells whose node it reads. One load and one store more than the
    /// fields themselves, and no read-modify-write, since nobody else writes the generation.
    #[inline]
    pub fn reset<Req>(&self, submission: &Submission<Req>, leader: u16) {
        self.reset_as(submission, leader, false);
    }

    /// [`reset`](Node::reset), for a request whose caller runs it, if `caller_runs`: its dispatch
    /// is granted to the caller rather than handed to the dispatch closure.
    #[inline]
    pub(crate) fn reset_as<Req>(
        &self,
        submission: &Submission<Req>,
        leader: u16,
        caller_runs: bool,
    ) {
        let generation = self.generation.load(Ordering::Relaxed).wrapping_add(1);
        self.generation.store(generation, Ordering::Relaxed);
        self.word.reset(Request::new(submission.profile));
        self.key.store(submission.key, Ordering::Relaxed);
        self.weight.store(submission.weight, Ordering::Relaxed);
        self.max_batch_size
            .store(submission.max_batch_size, Ordering::Relaxed);
        self.max_batch_weight
            .store(submission.max_batch_weight, Ordering::Relaxed);
        self.leader.store(leader, Ordering::Relaxed);
        self.next.store(0, Ordering::Relaxed);
        self.grant.reset(caller_runs);
        self.waker.let_go();
        self.readers.reset(1);
    }

    /// The grant word: whether the caller runs the request, and its grant.
    /// [`reset_as`](Node::reset_as), for an acquire: it shares nothing, and its waker slot may
    /// stay held.
    #[inline]
    pub(crate) fn reset_acquire(&self, profile: Profile, weight: u16) {
        let generation = self.generation.load(Ordering::Relaxed).wrapping_add(1);
        self.generation.store(generation, Ordering::Relaxed);
        self.word.reset(Request::new(profile));
        self.key.store(0, Ordering::Relaxed);
        self.weight.store(weight, Ordering::Relaxed);
        self.max_batch_size.store(u16::MAX, Ordering::Relaxed);
        self.max_batch_weight.store(u16::MAX, Ordering::Relaxed);
        self.leader.store(0, Ordering::Relaxed);
        self.next.store(0, Ordering::Relaxed);
        self.grant.want_slot();
        self.readers.reset(1);
    }

    #[inline]
    pub(crate) fn grant(&self) -> &AtomicGrant {
        &self.grant
    }

    #[inline]
    pub fn word(&self) -> &AtomicRequest {
        &self.word
    }

    /// Which claim of the index this is. Each [`reset`](Node::reset) moves it on by one, so a
    /// queue entry that carries another generation outlived its request. One relaxed load: an
    /// entry's push and pop order its generation as they order the rest of the reset, and
    /// [`Node::state_for`] leans on the reader word for what they do not.
    #[inline]
    pub fn generation(&self) -> u16 {
        self.generation.load(Ordering::Relaxed)
    }

    /// The word and the state of the request that `generation` names, or `None` if the node has
    /// moved on from it: for the scheduler, as it pops an entry. Five loads: the generation, the
    /// word, the two of [`Node::state`], and the generation again.
    ///
    /// An entry can outlive its request. One stuck behind a ring slot whose producer had not
    /// published is popped a tick late, by when its request may be finished, its index freed and
    /// claimed again, and the claimer part way through [`Node::reset`]. The first look at the
    /// generation rejects an entry whose request is long gone, before anything else is read; the
    /// second, one whose index was claimed again while this read. A claimer moves the generation
    /// on before it stores the reader word, and stores that with `Release`, so a state read from a
    /// claimer's reader word is followed by a load that finds the claimer's generation. A state
    /// read from the request's own reader word stays the request's: if it says finished, the
    /// scheduler leaves the request be, and if not, nothing can free the index while the scheduler
    /// acts on it, since only the scheduler finishes a request that was pushed to it. But for an
    /// acquire it does not attach, which it hands a slot with no group or leaves to wait as the
    /// sole waiter: that one is its caller's to finish from that moment, and the scheduler has
    /// done with it by then, its one entry popped; see `acquire::hand_slot`. One whose caller
    /// formed its dispatch itself was never pushed; see `acquire::dispatch_direct`. A promotion of
    /// it is, and that entry finds it in group zero, which is no group, or in the group the
    /// scheduler gave it, already started, or finished: the scheduler does nothing to it in any of
    /// them.
    ///
    /// The generation is sixteen bits, so an entry that outlives 65,536 claims of its index passes
    /// both looks and reads the claimer's request as its own. The claimer stores the reader
    /// word last, so a state read from it is the claimer's, waiting, and what is read after
    /// it, the leader and the link, is the claimer's too, never the claim before's. The word
    /// is read before it, though, so it can be the claim before's: the claimer's state paired
    /// with the claim before's word. The scheduler then acts on the claimer's request from the
    /// wrong word, perhaps before its payload is in, and the request's own entry finds it
    /// attached or rejected. From the wrong word it can skip the attach, if the word's priority is
    /// above the entry's ring, which leaves it to the request's own entry; reject it spuriously,
    /// if the word is cancelled or its profile is one the policy will not take; fail
    /// `attach_word`, if the word is in a group, which rejects it too; or attach it, the swap
    /// retrying from the claimer's word, in a group shaped by the wrong profile. Logic only:
    /// the reader count moves only by a claim the request then holds, as for any attach, and
    /// is given back once.
    #[inline]
    pub fn state_for(&self, generation: u16) -> Option<(Request, State)> {
        if self.generation() != generation {
            return None;
        }
        let word = self.word.load();
        let state = self.state();
        (self.generation() == generation).then_some((word, state))
    }

    #[inline]
    pub fn key(&self) -> u64 {
        self.key.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn weight(&self) -> u16 {
        self.weight.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn max_batch_size(&self) -> u16 {
        self.max_batch_size.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn max_batch_weight(&self) -> u16 {
        self.max_batch_weight.load(Ordering::Relaxed)
    }

    /// Whom to wake. By the one poller; registering a waker of the task registered last is one
    /// read and one comparison.
    ///
    /// ## Safety
    ///
    /// The one poller of the request, the holder of its ticket: no other `register`, and nothing
    /// that takes the waker out, runs at the same time, and every earlier registration or take
    /// of the waker happens before this call. A ticket polls with `&mut self`, and its claim
    /// came from the slab, whose release by the index's last holder, after its take, the claim
    /// acquired. See [`UniqueWaker::register`].
    #[inline]
    pub unsafe fn register(&self, waker: &Waker) {
        // SAFETY: the caller is the one poller, after every other write of the slot.
        unsafe { self.waker.register(waker) };
    }

    /// Wake whoever registered, and leave them registered. By whoever finishes the request,
    /// or grants it something: one `fetch_or`, one `wake_by_ref`, one compare-and-swap,
    /// holding the slot for the `wake_by_ref`; see [`UniqueWaker`'s hold](UniqueWaker#the-hold).
    #[inline]
    pub fn wake(&self) {
        self.waker.wake();
    }

    /// Take the registered waker out, to drop it once the index is free. By whoever frees the
    /// index, as it does. `None` if there is none, or if a finish's wake still holds the slot,
    /// which leaves the waker for the index's next claimer to replace.
    ///
    /// ## Safety
    ///
    /// Nobody polls the index: no ticket holds it, and it is not yet freed.
    #[inline]
    pub(crate) unsafe fn take_waker(&self) -> Option<Waker> {
        // SAFETY: no poller, by the caller's promise, and the next one claims after the release.
        unsafe { self.waker.take() }
    }

    /// The waker slot, for an acquire, which holds it as it waits.
    #[inline]
    pub(crate) fn waker(&self) -> &UniqueWaker {
        &self.waker
    }

    #[inline]
    pub fn readers(&self) -> &AtomicReaders {
        &self.readers
    }

    /// Where the request is in its life: the reader word's finished bit, then the word's role.
    /// Two loads, in that order. The scheduler attaches and detaches before it finishes, never
    /// after, so a first load that reads finished makes the second read the role the request
    /// finished with: done in a group, rejected off one. A finish that lands between the two
    /// reads as the state before it, waiting or attached, which is safe: nothing acts on a
    /// request before it reads finished, and the finish wakes whoever registered.
    #[inline]
    pub fn state(&self) -> State {
        let finished = self.readers.load().finished;
        match (self.word.load().role().in_group(), finished) {
            (false, false) => State::Queued,
            (true, false) => State::Scheduled,
            (false, true) => State::Rejected,
            (true, true) => State::Done,
        }
    }

    /// The word, and the state it and the reader word give: for the scheduler, of a request it
    /// knows is claimed. Two loads, where the word and then [`state`](Node::state) are three.
    /// Of a request that was pushed to it, the scheduler alone attaches, detaches and finishes, so
    /// for it the role in the word and the finished bit are of one moment in whichever order
    /// they are read; a caller's promotion or cancel moves neither. A dispatch its caller
    /// formed is attached before anything can name it, and finished once, by whoever ran it: a
    /// finish that lands between the two loads reads as attached, the state before it, and the
    /// scheduler settles which it is by the dispatch's grant word; see `attach_follower`.
    #[inline]
    pub(crate) fn word_and_state(&self) -> (Request, State) {
        let word = self.word.load();
        let state = match (word.role().in_group(), self.readers.load().finished) {
            (false, false) => State::Queued,
            (true, false) => State::Scheduled,
            (false, true) => State::Rejected,
            (true, true) => State::Done,
        };
        (word, state)
    }

    /// The request whose cell holds this one's response, or zero if its own does.
    #[inline]
    pub fn leader(&self) -> u16 {
        self.leader.load(Ordering::Relaxed)
    }

    /// This request reads `leader`'s response. By whoever just added a reader to `leader`.
    #[inline]
    pub fn set_leader(&self, leader: u16) {
        self.leader.store(leader, Ordering::Relaxed);
    }

    /// The member that joined the group after this one, or zero if none has. One load.
    #[inline]
    pub fn next(&self) -> u16 {
        self.next.load(Ordering::Acquire)
    }

    /// `next` joined the group after this one. By the scheduler, which alone links members. One
    /// store.
    #[inline]
    pub fn set_next(&self, next: u16) {
        self.next.store(next, Ordering::Release);
    }
}

impl Default for Node {
    fn default() -> Node {
        Node::new()
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{
        sync::Arc,
        thread,
    };

    use super::*;

    /// A request rejected and freed, an entry of it popped late, and a caller claiming its
    /// index again meanwhile: the scheduler reads that request, finished, or nothing; never
    /// the claimer's half-written node as the request's.
    #[test]
    fn loom_a_late_entry_never_reads_a_claimer_mid_reset() {
        loom::model(|| {
            let node = Arc::new(Node::new());
            node.reset(&Submission::new(Profile::read(), ()), 0);
            let generation = node.generation();
            node.readers().finish();
            assert!(node.readers().leave().last_out(), "the index is free");
            let claimer = {
                let node = Arc::clone(&node);
                thread::spawn(move || node.reset(&Submission::new(Profile::write(), ()), 0))
            };
            if let Some((_, state)) = node.state_for(generation) {
                assert_eq!(
                    state,
                    State::Rejected,
                    "read {state:?} for a rejected request"
                );
            }
            claimer.join().unwrap();
            assert_eq!(node.state_for(generation), None);
            assert_eq!(
                node.state_for(generation.wrapping_add(1)),
                Some((Request::new(Profile::write()), State::Queued))
            );
        });
    }

    /// The same, 65,535 claims later, so the claimer's generation is the late entry's again: a
    /// waiting request read through it is the claimer's, leader and link too, never the old
    /// claim's leader and group.
    #[test]
    fn loom_a_generation_come_round_reads_the_claimer_whole() {
        loom::model(|| {
            let node = Arc::new(Node::new());
            node.reset(&Submission::new(Profile::read(), ()), 7);
            node.set_next(9);
            let generation = node.generation();
            node.readers().finish();
            assert!(node.readers().leave().last_out(), "the index is free");
            node.generation
                .store(generation.wrapping_sub(1), Ordering::Relaxed);
            let claimer = {
                let node = Arc::clone(&node);
                thread::spawn(move || node.reset(&Submission::new(Profile::write(), ()), 0))
            };
            // The late entry is popped once the claimer has moved the generation round.
            while node.generation() != generation {
                thread::yield_now();
            }
            if let Some((_, State::Queued)) = node.state_for(generation) {
                assert_eq!((node.leader(), node.next()), (0, 0), "the claimer's");
            }
            claimer.join().unwrap();
        });
    }
}

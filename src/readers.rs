//! Who is still reading a request's response, and whether the scheduler is done with the
//! request. The index is freed by whoever makes the word read finished with nobody reading:
//! a [`leave`] whose prior word was one reader and finished, or a [`finish`] whose prior
//! word had no readers. Exactly one party sees that, so the release is exactly once with no
//! lock and no loop.
//!
//! ## The count
//!
//! Nothing bounds it but this. A clone of a response or another poll of a ticket is one more
//! reader, and a reader forgotten never leaves, so a caller can count as high as it likes at no
//! cost in memory; and if the count came round to one, the word would say last out with a live
//! response in the cell. So [`add`] looks at the word its `fetch_add` returns, as `Arc::clone`
//! does. At 2^30 it takes the reader back and panics, on the thread that asked. That is half the
//! field, and the half above it is the margin for adds that have counted and not yet taken
//! themselves back: one per thread, and no machine has 2^30 threads.
//!
//! The field is thirty-one bits because a limit a real fan-out can reach is no use: 32,768
//! followers each holding a response is 65,536 readers, with nothing forgotten.
//!
//! Only a clone, a poll or a [`Pool::follow`] looks for the limit. The scheduler's adds do not:
//! a panic there would take the pool down. Each of them is for a request index that takes a
//! claim through its leader, and an index holds one such claim at a time, so they sit at most
//! 65,535 above what the looking adds let in, in the margin beside the adds about to take
//! themselves back. See `AtomicReaders::add_unchecked`.
//!
//! [`add`]: AtomicReaders::add
//! [`leave`]: AtomicReaders::leave
//! [`finish`]: AtomicReaders::finish
//! [`Pool::follow`]: crate::pool::Pool::follow

use crate::sync::{
    AtomicU32,
    Ordering,
};

/// How many are reading the response cell, and whether the scheduler has finished the request.
/// Thirty-two bits: finished in the lowest and the count above it, so every move is one
/// instruction on a `u32`, and no carry or borrow reaches finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Readers {
    /// Who holds a claim on the cell: the ticket, each follower, each [`Response`] handed out.
    ///
    /// [`Response`]: crate::pool::Response
    pub count: u32,
    /// The scheduler is done: finished or rejected, nothing more will be put in the cell.
    pub finished: bool,
}

/// The finished bit, below the count.
const FINISHED: u32 = 1;

/// One reader, in the count field.
const ONE: u32 = FINISHED << 1;

/// How many readers a request may have: half of what the count field holds. See the module docs.
pub(crate) const LIMIT: u32 = 1 << (u32::BITS - 2);

impl Readers {
    #[inline(always)]
    pub const fn from_bits(bits: u32) -> Readers {
        Readers {
            count: bits >> 1,
            finished: bits & FINISHED != 0,
        }
    }

    #[inline(always)]
    pub const fn to_bits(self) -> u32 {
        (self.count << 1) | if self.finished { FINISHED } else { 0 }
    }

    /// Was this the one reader left of a finished request? The [`leave`] that found it so
    /// frees the index.
    ///
    /// [`leave`]: AtomicReaders::leave
    #[inline(always)]
    pub const fn last_out(self) -> bool {
        self.count == 1 && self.finished
    }

    /// Was nobody reading? The [`finish`] that found it so frees the index.
    ///
    /// [`finish`]: AtomicReaders::finish
    #[inline(always)]
    pub const fn deserted(self) -> bool {
        self.count == 0
    }
}

/// The fields do not overlap, and a word comes back from its bits unchanged at both ends.
const _: () = {
    assert!(FINISHED < ONE, "finished sits below the count");
    let full = Readers::from_bits(
        Readers {
            count: u32::MAX >> 1,
            finished: true,
        }
        .to_bits(),
    );
    assert!(full.count == u32::MAX >> 1 && full.finished);
    let empty = Readers::from_bits(
        Readers {
            count: 0,
            finished: false,
        }
        .to_bits(),
    );
    assert!(empty.count == 0 && !empty.finished);
};

/// A reader count that others move while the scheduler finishes it. [`add`] is one
/// `fetch_add`, [`leave`] one `fetch_sub`, [`finish`] one `fetch_or`; each returns the word as
/// it was, which is what says whether this call freed the index. None of them loops. An `add`
/// that finds the count at its limit makes one `fetch_sub` more, and panics.
///
/// An add is made only by a holder of a claim on the request, or of a claim on a request that
/// holds one, so the word never reads finished with nobody reading while someone is about to
/// add: the index stays claimed until the last reader is out.
///
/// [`add`]: AtomicReaders::add
/// [`leave`]: AtomicReaders::leave
/// [`finish`]: AtomicReaders::finish
pub struct AtomicReaders(AtomicU32);

impl AtomicReaders {
    pub fn new(readers: Readers) -> AtomicReaders {
        AtomicReaders(AtomicU32::new(readers.to_bits()))
    }

    #[inline]
    pub fn load(&self) -> Readers {
        Readers::from_bits(self.0.load(Ordering::Acquire))
    }

    /// Start over with `count` readers and the scheduler not done. For the slab's claimer
    /// only, before the index is published. One store, with `Release`: the scheduler may read
    /// it through a late entry of the request before, and must then see the generation the
    /// claimer moved on first; see [`Node::state_for`](crate::node::Node::state_for).
    #[inline]
    pub fn reset(&self, count: u32) {
        self.0.store(
            Readers {
                count,
                finished: false,
            }
            .to_bits(),
            Ordering::Release,
        );
    }

    /// One more reader. One `fetch_add`. Returns the word as it was.
    ///
    /// ## Panics
    ///
    /// Panics if the request has 2^30 readers already, after one `fetch_sub` that takes this one
    /// back, so the word is as it was and whoever catches the panic may carry on.
    #[inline]
    pub fn add(&self) -> Readers {
        let prior = Readers::from_bits(self.0.fetch_add(ONE, Ordering::AcqRel));
        if prior.count >= LIMIT {
            self.overflow();
        }
        prior
    }

    /// One more reader, with no look at the limit: the `fetch_add` alone. For the scheduler,
    /// which must not panic.
    ///
    /// ## Safety
    ///
    /// The add is for a request index that takes its one claim through its leader, which is
    /// this request, and is made under a claim on it, held directly or through a request that
    /// holds one. An index holds one claim through its leader at a time, so such adds sit at
    /// most 65,535 above the limit the looking adds keep to, and with the adds about to take
    /// themselves back, one per thread, still far below the top of the field: the count never
    /// carries out of it, nor comes round to one.
    #[inline]
    pub(crate) unsafe fn add_unchecked(&self) -> Readers {
        Readers::from_bits(self.0.fetch_add(ONE, Ordering::AcqRel))
    }

    /// An `add` that found the count at its limit. Out of line, so an `add` is the `fetch_add`,
    /// one test and one branch never taken.
    #[cold]
    #[inline(never)]
    fn overflow(&self) -> ! {
        self.0.fetch_sub(ONE, Ordering::AcqRel);
        panic!("too many readers of one response");
    }

    /// One reader out. One `fetch_sub`. Returns the word as it was: if that was
    /// [`last_out`](Readers::last_out), this call frees the index.
    #[inline]
    pub fn leave(&self) -> Readers {
        let prior = Readers::from_bits(self.0.fetch_sub(ONE, Ordering::AcqRel));
        debug_assert!(prior.count > 0, "left a cell nobody was reading");
        prior
    }

    /// One reader out, by a holder of one claim: `true` if this frees the index. One load, and
    /// one `fetch_sub` only if the load does not settle it.
    ///
    /// A word that reads one reader and finished is the caller's claim alone: an add is made
    /// only under a claim, and the caller holds the only one, so nobody can add; and the
    /// scheduler is done, so nothing else moves the word. The caller is the last out, with no
    /// write at all, and the word goes on reading one reader until the index's next claimer
    /// resets it, which nothing reads in between: a free index is nobody's to read. Any other
    /// word is a [`leave`](AtomicReaders::leave), and [`last_out`](Readers::last_out) of what it
    /// returns.
    #[inline]
    pub(crate) fn leave_frees(&self) -> bool {
        self.load().last_out() || self.leave().last_out()
    }

    /// The scheduler is done with the request. One `fetch_or`, once. Returns the word as it
    /// was: if that was [`deserted`](Readers::deserted), this call frees the index.
    #[inline]
    pub fn finish(&self) -> Readers {
        let prior = Readers::from_bits(self.0.fetch_or(FINISHED, Ordering::AcqRel));
        debug_assert!(!prior.finished, "finished once");
        prior
    }

    /// Finished, with nobody reading: for the one party that knows of the request, as it frees
    /// the index. One store.
    #[inline]
    pub(crate) fn close(&self) {
        self.0.store(FINISHED, Ordering::Release);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::panic::catch_unwind;

    use super::*;

    #[test]
    fn the_word_round_trips_through_its_bits() {
        for count in [0, 1, 2, LIMIT, u32::MAX >> 1] {
            for finished in [false, true] {
                let readers = Readers { count, finished };
                assert_eq!(Readers::from_bits(readers.to_bits()), readers);
            }
        }
        assert_eq!(
            Readers::from_bits(FINISHED | (3 * ONE)),
            Readers {
                count: 3,
                finished: true
            }
        );
        assert_eq!(
            Readers {
                count: u32::MAX,
                finished: false
            }
            .to_bits(),
            !FINISHED,
            "a count too big for the field stays out of the finished bit"
        );
    }

    /// A leave too many, without the debug assertion that catches it.
    #[test]
    fn a_borrow_leaves_finished_alone() {
        let word = AtomicReaders::new(Readers {
            count: 0,
            finished: true,
        });
        word.0.fetch_sub(ONE, Ordering::AcqRel);
        assert!(word.load().finished);
    }

    #[test]
    fn an_add_past_sixteen_bits_leaves_finished_alone() {
        let word = AtomicReaders::new(Readers {
            count: u16::MAX.into(),
            finished: true,
        });
        word.add();
        let now = word.load();
        assert_eq!(u64::from(now.count), 1 << 16);
        assert!(now.finished);
    }

    #[test]
    fn an_add_at_the_limit_takes_itself_back_and_panics() {
        let word = AtomicReaders::new(Readers {
            count: LIMIT - 1,
            finished: true,
        });
        assert_eq!(word.add().count, LIMIT - 1, "the last that fits");
        for _ in 0..2 {
            assert!(catch_unwind(|| word.add()).is_err());
            assert_eq!(
                word.load(),
                Readers {
                    count: LIMIT,
                    finished: true
                },
                "as it found it"
            );
        }
        assert!(!word.leave().last_out(), "and a reader may still leave");
        assert_eq!(word.add().count, LIMIT - 1, "or come, once one has");
    }

    #[test]
    fn every_move_returns_the_prior_word() {
        let word = AtomicReaders::new(Readers {
            count: 1,
            finished: false,
        });
        assert_eq!(
            word.add(),
            Readers {
                count: 1,
                finished: false
            }
        );
        assert_eq!(
            word.leave(),
            Readers {
                count: 2,
                finished: false
            }
        );
        assert_eq!(
            word.finish(),
            Readers {
                count: 1,
                finished: false
            }
        );
        assert_eq!(
            word.load(),
            Readers {
                count: 1,
                finished: true
            }
        );
        word.reset(1);
        assert_eq!(
            word.load(),
            Readers {
                count: 1,
                finished: false
            }
        );
    }

    #[test]
    fn the_last_reader_out_of_a_finished_request_frees_it() {
        let word = AtomicReaders::new(Readers {
            count: 2,
            finished: false,
        });
        assert!(!word.leave().last_out(), "not finished yet");
        assert!(!word.finish().deserted(), "one still reading");
        assert!(word.leave().last_out());
        assert!(word.load().deserted());
    }

    #[test]
    fn the_one_reader_of_a_finished_request_leaves_with_a_load() {
        let word = AtomicReaders::new(Readers {
            count: 2,
            finished: false,
        });
        assert!(!word.leave_frees(), "not finished: one fetch_sub");
        assert_eq!(word.load().count, 1);
        word.finish();
        assert!(word.leave_frees(), "the one reader of a finished request");
        assert_eq!(
            word.load(),
            Readers {
                count: 1,
                finished: true
            },
            "with no write: the index is free and the next claimer resets the word"
        );
        let word = AtomicReaders::new(Readers {
            count: 2,
            finished: true,
        });
        assert!(!word.leave_frees(), "another still reads");
        assert!(word.leave_frees());
    }

    #[test]
    fn a_finish_that_finds_nobody_frees_it() {
        let word = AtomicReaders::new(Readers {
            count: 1,
            finished: false,
        });
        assert!(!word.leave().last_out());
        assert!(word.finish().deserted());
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use std::panic::{
        AssertUnwindSafe,
        catch_unwind,
    };

    use loom::{
        sync::Arc,
        thread,
    };

    use super::*;

    /// Two readers leave while the scheduler finishes: exactly one of the three frees the
    /// index.
    #[test]
    fn loom_exactly_one_frees_the_index() {
        loom::model(|| {
            let word = Arc::new(AtomicReaders::new(Readers {
                count: 2,
                finished: false,
            }));
            let readers: Vec<_> = (0..2)
                .map(|_| {
                    let word = Arc::clone(&word);
                    thread::spawn(move || word.leave().last_out())
                })
                .collect();
            let finisher = {
                let word = Arc::clone(&word);
                thread::spawn(move || word.finish().deserted())
            };
            let mut freed = usize::from(finisher.join().unwrap());
            for reader in readers {
                freed += usize::from(reader.join().unwrap());
            }
            assert_eq!(freed, 1, "freed {freed} times");
            assert_eq!(
                word.load(),
                Readers {
                    count: 0,
                    finished: true
                }
            );
        });
    }

    /// The same, with the readers leaving as the pool's readers do, by a load when it settles
    /// it: still exactly one frees the index, and only once nobody else can be reading.
    #[test]
    fn loom_exactly_one_frees_the_index_leaving_by_load() {
        use crate::sync::UnsafeCell;

        loom::model(|| {
            let word = Arc::new(AtomicReaders::new(Readers {
                count: 2,
                finished: false,
            }));
            // The response cell: each reader reads it before it leaves, and whoever frees the
            // index empties it, which loom checks comes after every read.
            let cell = Arc::new(UnsafeCell::new(7u64));
            let free = |cell: &UnsafeCell<u64>| {
                // SAFETY: the freer is the last out; loom checks it.
                cell.with_mut(|value| unsafe { *value = 0 });
            };
            let readers: Vec<_> = (0..2)
                .map(|_| {
                    let (word, cell) = (Arc::clone(&word), Arc::clone(&cell));
                    thread::spawn(move || {
                        // SAFETY: a reader with a claim; loom checks nobody writes meanwhile.
                        assert_eq!(cell.with(|value| unsafe { *value }), 7);
                        let frees = word.leave_frees();
                        if frees {
                            free(&cell);
                        }
                        frees
                    })
                })
                .collect();
            let finisher = {
                let (word, cell) = (Arc::clone(&word), Arc::clone(&cell));
                thread::spawn(move || {
                    let frees = word.finish().deserted();
                    if frees {
                        free(&cell);
                    }
                    frees
                })
            };
            let mut freed = usize::from(finisher.join().unwrap());
            for reader in readers {
                freed += usize::from(reader.join().unwrap());
            }
            assert_eq!(freed, 1, "freed {freed} times");
            assert!(word.load().finished);
        });
    }

    /// Two adds race a leave at the limit, which makes room for one: however they fall, an add
    /// rejected takes itself back, so the word ends at what stuck.
    #[test]
    fn loom_an_add_rejected_at_the_limit_takes_itself_back() {
        loom::model(|| {
            let word = Arc::new(AtomicReaders::new(Readers {
                count: LIMIT,
                finished: true,
            }));
            let adders: Vec<_> = (0..2)
                .map(|_| {
                    let word = Arc::clone(&word);
                    thread::spawn(move || catch_unwind(AssertUnwindSafe(|| word.add())).is_ok())
                })
                .collect();
            let prior = word.leave();
            assert!(!prior.last_out());
            let stuck: u32 = adders
                .into_iter()
                .map(|adder| u32::from(adder.join().unwrap()))
                .sum();
            assert!(stuck <= 1, "room for one");
            assert_eq!(
                word.load(),
                Readers {
                    count: LIMIT - 1 + stuck,
                    finished: true
                }
            );
        });
    }
}

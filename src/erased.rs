//! A value whose type the pool has forgotten: [`Erased`], what a
//! [`DynamicPool`](crate::DynamicPool) carries.
//!
//! A [`Pool`](crate::Pool) carries one type of payload and one of response. A `DynamicPool` is a
//! `Pool<Erased, Erased>`: each payload and each response goes in as an `Erased` and comes out
//! by a downcast to the type its caller named, so one pool stands behind work of many kinds.
//!
//! A value of up to three words that is aligned to no more than a word lies inline, and erasing
//! it allocates nothing: `()`, a `u64`, an `Arc`, a `Box`, a `String`, a `Vec`, an
//! `Option<String>`. Anything larger, or aligned more strictly, is boxed: a `[u64; 4]`, and a
//! `u128` where its alignment is sixteen.
//!
//! The inline bytes are `MaybeUninit<u8>`, not words, so a pointer kept there keeps its
//! provenance wherever the value is moved, and a value with padding is no trouble. The empty
//! array of pointers beside them is there for its alignment.

use core::{
    any::TypeId,
    fmt,
    mem::{
        ManuallyDrop,
        MaybeUninit,
    },
    ptr,
};

/// Opaque type-erased value used as the payload and response type of [`DynamicPool`](crate::DynamicPool)
/// (`Pool<Erased, Erased>`).
///
/// Occupies four words (one vtable pointer plus three words of storage). Values up to three
/// words with alignment up to one word (such as `()`, `u64`, `Arc`, `Box`, `String`, `Vec`, and
/// `Option<String>`) are stored inline without allocating; larger or over-aligned values are
/// boxed automatically. Constructed and downcast internally by [`DynamicPool::share`](crate::DynamicPool::share),
/// [`DynamicPool::batch`](crate::DynamicPool::batch), and their fallible counterparts.
pub struct Erased {
    vtable: &'static VTable,
    storage: Storage,
}

/// How many bytes lie inline: three words.
const INLINE: usize = 3 * size_of::<*const ()>();

/// The strictest alignment that lies inline: a word's.
const ALIGN: usize = align_of::<*const ()>();

/// The value, or the pointer to its box, as bytes aligned to a word.
#[repr(C)]
struct Storage {
    _align: [*const (); 0],
    bytes: [MaybeUninit<u8>; INLINE],
}

/// What is kept of the type: which it is, and how to drop a value of it where it lies.
struct VTable {
    type_id: fn() -> TypeId,
    /// ## Safety
    ///
    /// The storage holds a value of the vtable's type, as [`Erased::new`] left it, and is not
    /// used again.
    drop: unsafe fn(*mut Storage),
}

// SAFETY: an `Erased` owns one value of a type that is `Send` and `Sync`, inline or in a box
// nothing else points to, and a reference to a vtable of two function pointers. `new` is the
// only way to make one, and asks both of the type.
unsafe impl Send for Erased {}
// SAFETY: as above. Through a shared `Erased` the value is only ever read by reference.
unsafe impl Sync for Erased {}

impl Erased {
    /// Does a `T` lie inline, with no allocation?
    #[inline(always)]
    pub(crate) const fn is_inline<T>() -> bool {
        size_of::<T>() <= INLINE && align_of::<T>() <= ALIGN
    }

    /// `value`, its type forgotten. Allocates only if a `T` does not lie
    /// [inline](Erased::is_inline).
    #[inline]
    pub(crate) fn new<T: Send + Sync + 'static>(value: T) -> Erased {
        let mut storage = Storage {
            _align: [],
            bytes: [MaybeUninit::uninit(); INLINE],
        };
        if const { Erased::is_inline::<T>() } {
            // SAFETY: a `T` fits in the bytes, which are aligned to a word and so to a `T`.
            unsafe { storage.bytes.as_mut_ptr().cast::<T>().write(value) };
        } else {
            let boxed = Box::into_raw(Box::new(value));
            // SAFETY: a pointer is one word of the three, and aligned as the bytes are.
            unsafe { storage.bytes.as_mut_ptr().cast::<*mut T>().write(boxed) };
        }
        Erased {
            vtable: vtable_for::<T>(),
            storage,
        }
    }

    /// Is the value a `T`?
    #[inline]
    pub(crate) fn is<T: 'static>(&self) -> bool {
        (self.vtable.type_id)() == TypeId::of::<T>()
    }

    /// The value, if it is a `T`.
    #[inline]
    pub(crate) fn downcast_ref<T: 'static>(&self) -> Option<&T> {
        if !self.is::<T>() {
            return None;
        }
        let bytes = self.storage.bytes.as_ptr();
        if const { Erased::is_inline::<T>() } {
            // SAFETY: it is a `T`, so `new` wrote a `T` inline, and it lives as long as `self`.
            Some(unsafe { &*bytes.cast::<T>() })
        } else {
            // SAFETY: it is a `T`, so `new` wrote the pointer to its box, which `self` owns.
            Some(unsafe { &**bytes.cast::<*mut T>() })
        }
    }

    /// The value, if it is a `T`; otherwise itself again, untouched.
    #[inline]
    pub(crate) fn downcast<T: 'static>(self) -> Result<T, Erased> {
        if !self.is::<T>() {
            return Err(self);
        }
        // The value moves out here, so the drop that would run it again does not.
        let this = ManuallyDrop::new(self);
        let bytes = this.storage.bytes.as_ptr();
        if const { Erased::is_inline::<T>() } {
            // SAFETY: it is a `T`, written inline by `new`, and read out once: `this` is not
            // dropped.
            Ok(unsafe { bytes.cast::<T>().read() })
        } else {
            // SAFETY: it is a `T`, in the box `new` made, whose pointer is read out once: the
            // box is this call's to take apart.
            Ok(*unsafe { Box::from_raw(*bytes.cast::<*mut T>()) })
        }
    }
}

impl Drop for Erased {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: the storage is as `new` left it for the vtable's type: a downcast that moved
        // the value out forgot the `Erased` it took it from. And this is its last use.
        unsafe { (self.vtable.drop)(&mut self.storage) };
    }
}

impl fmt::Debug for Erased {
    /// Nothing of the value: its type is forgotten, and need not be `Debug`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Erased(..)")
    }
}

/// The vtable of `T`: a constant, so a reference to it is good for ever. Two types' vtables
/// may share an address and one type's may have several, so a type is told by its
/// [`TypeId`], never by the pointer.
const fn vtable_for<T: 'static>() -> &'static VTable {
    &VTable {
        type_id: TypeId::of::<T>,
        drop: drop_erased::<T>,
    }
}

/// Drop the `T` in `storage`, and its box if it has one.
///
/// ## Safety
///
/// `storage` holds a `T` as [`Erased::new`] left it, and is not used again.
unsafe fn drop_erased<T: 'static>(storage: *mut Storage) {
    // SAFETY: the caller's: `storage` is a live `Storage`.
    let bytes = unsafe { (*storage).bytes.as_mut_ptr() };
    if const { Erased::is_inline::<T>() } {
        // SAFETY: the caller's: a `T` lies inline, and is dropped once.
        unsafe { ptr::drop_in_place(bytes.cast::<T>()) };
    } else {
        // SAFETY: the caller's: the bytes begin with the pointer to the box `new` made, which
        // is taken apart once.
        drop(unsafe { Box::from_raw(*bytes.cast::<*mut T>()) });
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        mem,
        sync::{
            Arc,
            atomic::{
                AtomicUsize,
                Ordering,
            },
        },
        thread,
    };

    use super::*;

    /// A value of `N` words that counts its drops.
    struct Counted<const N: usize>(Arc<AtomicUsize>, [usize; N]);

    impl<const N: usize> Drop for Counted<N> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[repr(align(64))]
    struct Wide(u8);

    #[repr(align(32))]
    struct WideAndEmpty;

    #[test]
    fn an_erased_value_is_four_words_and_an_option_of_one_no_more() {
        assert_eq!(size_of::<Erased>(), 4 * size_of::<usize>());
        assert_eq!(align_of::<Erased>(), align_of::<usize>());
        assert_eq!(size_of::<Option<Erased>>(), size_of::<Erased>());
    }

    #[test]
    fn what_fits_three_words_at_a_words_alignment_lies_inline() {
        assert!(Erased::is_inline::<()>());
        assert!(Erased::is_inline::<u64>());
        assert!(Erased::is_inline::<[usize; 3]>());
        assert!(Erased::is_inline::<String>());
        assert!(Erased::is_inline::<Vec<u8>>());
        assert!(Erased::is_inline::<Option<String>>());
        assert!(Erased::is_inline::<Arc<u8>>());
        assert!(Erased::is_inline::<Box<u8>>());
        assert!(!Erased::is_inline::<[usize; 4]>(), "too large");
        assert!(!Erased::is_inline::<Wide>(), "too strictly aligned");
        assert!(
            !Erased::is_inline::<WideAndEmpty>(),
            "though it has no size"
        );
        // Sixteen bytes, and boxed wherever it is aligned to sixteen.
        assert_eq!(
            Erased::is_inline::<u128>(),
            align_of::<u128>() <= align_of::<usize>()
        );
    }

    /// The round trip for a `Counted<N>`: read by reference, refused as another type and
    /// handed back whole, taken out by value, and dropped once either way.
    fn round_trip<const N: usize>(inline: bool) {
        assert_eq!(Erased::is_inline::<Counted<N>>(), inline);
        let drops = Arc::new(AtomicUsize::new(0));
        let erased = Erased::new(Counted::<N>(drops.clone(), [7; N]));
        assert!(erased.is::<Counted<N>>());
        assert!(!erased.is::<u64>());
        assert_eq!(erased.downcast_ref::<Counted<N>>().unwrap().1, [7; N]);
        assert!(erased.downcast_ref::<u64>().is_none());
        let erased = erased.downcast::<u64>().unwrap_err();
        assert_eq!(drops.load(Ordering::Relaxed), 0, "handed back whole");
        let value = erased.downcast::<Counted<N>>().ok().unwrap();
        assert_eq!(value.1, [7; N]);
        assert_eq!(drops.load(Ordering::Relaxed), 0, "moved out, not dropped");
        drop(value);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        drop(Erased::new(Counted::<N>(drops.clone(), [0; N])));
        assert_eq!(drops.load(Ordering::Relaxed), 2, "dropped where it lay");
    }

    #[test]
    fn a_value_that_lies_inline_comes_back_as_it_went_and_is_dropped_once() {
        round_trip::<0>(true);
        round_trip::<2>(true);
    }

    #[test]
    fn a_value_that_is_boxed_comes_back_as_it_went_and_is_dropped_once() {
        round_trip::<3>(false);
        round_trip::<8>(false);
    }

    #[test]
    fn a_value_aligned_past_a_word_is_boxed_at_its_own_alignment() {
        let erased = Erased::new(Wide(3));
        let wide = erased.downcast_ref::<Wide>().unwrap();
        assert_eq!(wide.0, 3);
        assert!(ptr::from_ref(wide).is_aligned());
        assert_eq!(erased.downcast::<Wide>().ok().unwrap().0, 3);

        // With no size there is nothing to allocate, and the box frees nothing.
        let erased = Erased::new(WideAndEmpty);
        assert!(ptr::from_ref(erased.downcast_ref::<WideAndEmpty>().unwrap()).is_aligned());
        drop(erased);

        let erased = Erased::new(u128::MAX);
        assert_eq!(erased.downcast_ref::<u128>(), Some(&u128::MAX));
    }

    #[test]
    fn nothing_is_a_value_too() {
        let erased = Erased::new(());
        assert!(erased.is::<()>());
        erased.downcast::<()>().ok().unwrap();
    }

    /// Under Miri with strict provenance this is the test of the bytes: a pointer kept inline
    /// is still a pointer after every kind of move the pool makes of a cell's value.
    #[test]
    fn a_pointer_kept_inline_survives_every_move() {
        let mut values = vec![
            Erased::new(Box::new(5u32)),
            Erased::new(String::from("on the heap, behind a pointer")),
        ];
        values.reserve(64);
        values.swap(0, 1);
        // Written into a cell and read out by pointer, as a handoff does.
        let mut cell = MaybeUninit::<Erased>::uninit();
        cell.write(values.pop().unwrap());
        // SAFETY: written just above, and read once.
        let moved = unsafe { cell.as_ptr().read() };
        let mut held = Some(moved);
        let mut other = Some(values.pop().unwrap());
        mem::swap(&mut held, &mut other);
        assert_eq!(
            held.take().unwrap().downcast::<String>().ok().unwrap(),
            "on the heap, behind a pointer"
        );
        assert_eq!(
            *other.take().unwrap().downcast::<Box<u32>>().ok().unwrap(),
            5
        );
    }

    #[test]
    fn an_erased_value_is_read_from_any_thread_and_taken_on_another() {
        const fn crosses<T: Send + Sync>() {}
        crosses::<Erased>();
        let erased = Arc::new(Erased::new(vec![1u8, 2, 3]));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let erased = erased.clone();
                thread::spawn(move || erased.downcast_ref::<Vec<u8>>().unwrap().len())
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.join().unwrap(), 3);
        }
        let erased = Arc::try_unwrap(erased).unwrap();
        let taken = thread::spawn(move || erased.downcast::<Vec<u8>>().ok().unwrap());
        assert_eq!(taken.join().unwrap(), [1, 2, 3]);
    }

    #[test]
    fn an_erased_value_says_nothing_of_itself() {
        assert_eq!(format!("{:?}", Erased::new(7u64)), "Erased(..)");
    }
}

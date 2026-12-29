//! The scheduler's table from key to open group: open addressing in one slice, sized when the
//! pool is made, so finding, naming and forgetting a key allocate nothing.
//!
//! Each standing group names at most one key, and the table has at least twice as many slots
//! as there are groups, so it is never more than half full and a probe is a slot or two. A key
//! is hashed by one multiply, by 2^64 over the golden ratio, keeping the top bits, which
//! spreads neighbouring keys apart; zero is no key, so it marks an empty slot. A run of slots
//! is probed in order and wraps round the end. Forgetting a key shifts back whatever behind
//! it may move closer to home, so no slot is ever a tombstone.

/// 2^64 over the golden ratio, rounded down. It is odd, so multiplying by it loses nothing.
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;

/// Which group is open for each key, as `(key, group)` slots.
pub(crate) struct Keys {
    /// A power of two of them; key zero marks an empty one.
    slots: Box<[(u64, u16)]>,
    /// How far to shift a hash right to leave an index into `slots`.
    shift: u32,
}

impl Keys {
    /// Room for the keys of `groups` groups: twice as many slots, rounded up to a power of two.
    pub(crate) fn for_groups(groups: u16) -> Keys {
        let len = (2 * groups as usize).next_power_of_two().max(2);
        Keys {
            slots: vec![(0, 0); len].into_boxed_slice(),
            shift: u64::BITS - len.trailing_zeros(),
        }
    }

    /// The group open for `key`, if any. Zero is no key and has none.
    #[inline]
    pub(crate) fn get(&self, key: u64) -> Option<u16> {
        if key == 0 {
            return None;
        }
        let (held, group) = self.slots[self.find(key)?];
        (held == key).then_some(group)
    }

    /// `group` is open for `key`, in place of any group that was. `false` if the table is full
    /// without `key`, which its size rules out, or if `key` is zero.
    #[inline]
    pub(crate) fn insert(&mut self, key: u64, group: u16) -> bool {
        if key == 0 {
            return false;
        }
        let Some(at) = self.find(key) else {
            return false;
        };
        self.slots[at] = (key, group);
        true
    }

    /// As [`insert`](Keys::insert), for a key that is not zero in a table with room for it:
    /// `group` is open for `key`, and the group that was, if the key named one, is returned.
    #[inline]
    pub(crate) fn rename(&mut self, key: u64, group: u16) -> Option<u16> {
        debug_assert!(key != 0, "zero is no key");
        let Some(at) = self.find(key) else {
            debug_assert!(false, "a slot for every group");
            return None;
        };
        let (held, was) = self.slots[at];
        self.slots[at] = (key, group);
        (held == key).then_some(was)
    }

    /// `group` is no longer open for `key`. Only if `key` still names `group`: a newer group for
    /// the same key keeps it. `true` if it was forgotten.
    #[inline]
    pub(crate) fn remove(&mut self, key: u64, group: u16) -> bool {
        if key == 0 {
            return false;
        }
        match self.find(key) {
            Some(at) if self.slots[at] == (key, group) => {
                self.close(at);
                true
            }
            _ => false,
        }
    }

    /// Where `key` hashes to.
    #[inline]
    fn home(&self, key: u64) -> usize {
        (key.wrapping_mul(GOLDEN) >> self.shift) as usize
    }

    /// The slot holding `key`, or else the empty slot that ends its run; `None` if the table
    /// is full without it.
    #[inline]
    fn find(&self, key: u64) -> Option<usize> {
        let mask = self.slots.len() - 1;
        let mut at = self.home(key);
        for _ in 0..self.slots.len() {
            let held = self.slots[at].0;
            if held == key || held == 0 {
                return Some(at);
            }
            at = (at + 1) & mask;
        }
        None
    }

    /// Empty the slot at `hole` and close the gap: each entry further along the run whose way
    /// from home passes the hole moves back into it, leaving its own slot as the hole, until
    /// the run ends. No run has a gap, so a probe may stop at the first empty slot.
    fn close(&mut self, mut hole: usize) {
        let mask = self.slots.len() - 1;
        let mut at = hole;
        for _ in 1..self.slots.len() {
            at = (at + 1) & mask;
            let key = self.slots[at].0;
            if key == 0 {
                break;
            }
            // On its way from home if the hole is no further back from it than home is.
            if at.wrapping_sub(self.home(key)) & mask >= at.wrapping_sub(hole) & mask {
                self.slots[hole] = self.slots[at];
                hole = at;
            }
        }
        self.slots[hole] = (0, 0);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    /// Keys that hash to `home` in `keys`, smallest first.
    fn homed_at(keys: &Keys, home: usize) -> impl Iterator<Item = u64> + '_ {
        (1..).filter(move |&key| keys.home(key) == home)
    }

    /// The key in each slot, zero for an empty one.
    fn held(keys: &Keys) -> Vec<u64> {
        keys.slots.iter().map(|&(key, _)| key).collect()
    }

    #[test]
    fn a_key_renamed_says_which_group_it_named_before() {
        let mut keys = Keys::for_groups(4);
        assert_eq!(keys.rename(7, 1), None, "it named none");
        assert_eq!(keys.get(7), Some(1));
        assert_eq!(keys.rename(7, 2), Some(1), "the group it named");
        assert_eq!(keys.get(7), Some(2));
        assert!(!keys.remove(7, 1), "which names it no longer");
        assert!(keys.remove(7, 2));
        assert_eq!(keys.rename(7, 3), None, "forgotten: it named none again");
    }

    #[test]
    fn a_key_names_its_group_until_it_is_removed() {
        let mut keys = Keys::for_groups(4);
        assert_eq!(keys.slots.len(), 8, "twice the groups, a power of two");
        assert_eq!(keys.get(7), None);
        assert!(keys.insert(7, 1));
        assert!(keys.insert(9, 2));
        assert_eq!((keys.get(7), keys.get(9)), (Some(1), Some(2)));
        assert!(keys.insert(7, 3), "a newer group takes the key");
        assert_eq!(keys.get(7), Some(3));
        assert!(!keys.remove(7, 1), "the older group no longer has it");
        assert_eq!(keys.get(7), Some(3));
        assert!(keys.remove(7, 3));
        assert_eq!(keys.get(7), None);
        assert!(!keys.remove(7, 3), "forgotten once");
        assert_eq!(keys.get(9), Some(2), "the others stay");
    }

    #[test]
    fn zero_is_no_key() {
        let mut keys = Keys::for_groups(4);
        assert!(!keys.insert(0, 1));
        assert_eq!(keys.get(0), None);
        assert!(!keys.remove(0, 0));
        assert!(held(&keys).iter().all(|&key| key == 0), "nothing written");
    }

    #[test]
    fn keys_that_collide_probe_past_one_another_and_close_up_when_one_goes() {
        let mut keys = Keys::for_groups(8);
        let three: Vec<u64> = homed_at(&keys, 3).take(2).collect();
        let five = homed_at(&keys, 5).next().unwrap();
        for (group, key) in [(1, three[0]), (2, three[1]), (3, five)] {
            assert!(keys.insert(key, group));
        }
        assert_eq!(
            held(&keys)[3..6],
            [three[0], three[1], five],
            "in a run from 3"
        );
        assert!(keys.remove(three[0], 1));
        assert_eq!(
            held(&keys)[3..6],
            [three[1], 0, five],
            "the one homed at 3 moves back; the one at home stays"
        );
        assert_eq!(
            (keys.get(three[0]), keys.get(three[1]), keys.get(five)),
            (None, Some(2), Some(3))
        );
    }

    #[test]
    fn a_run_wraps_round_the_end_and_closes_up_across_it() {
        let mut keys = Keys::for_groups(4);
        let end = keys.slots.len() - 1;
        let last: Vec<u64> = homed_at(&keys, end).take(3).collect();
        let first = homed_at(&keys, 0).next().unwrap();
        for (group, key) in [(1, last[0]), (2, last[1]), (3, last[2]), (4, first)] {
            assert!(keys.insert(key, group));
        }
        let slots = held(&keys);
        assert_eq!(
            [slots[end], slots[0], slots[1], slots[2]],
            [last[0], last[1], last[2], first],
            "on from the end, round to the start"
        );
        assert!(keys.remove(last[0], 1));
        let slots = held(&keys);
        assert_eq!(
            [slots[end], slots[0], slots[1], slots[2]],
            [last[1], last[2], first, 0],
            "each moves back one, across the end"
        );
        for (group, key) in [(2, last[1]), (3, last[2]), (4, first)] {
            assert_eq!(keys.get(key), Some(group));
        }
    }

    #[test]
    fn a_full_table_rejects_a_new_key() {
        let mut keys = Keys::for_groups(1);
        assert_eq!(keys.slots.len(), 2);
        assert!(keys.insert(1, 1));
        assert!(keys.insert(2, 2));
        assert!(!keys.insert(3, 3), "full");
        assert_eq!(
            keys.get(3),
            None,
            "a probe with no empty slot to stop at still ends"
        );
        assert!(keys.insert(2, 4), "a key it holds may name another group");
        assert!(keys.remove(1, 1));
        assert!(keys.insert(3, 3), "room again");
        assert_eq!(
            (keys.get(1), keys.get(2), keys.get(3)),
            (None, Some(4), Some(3))
        );
    }
}

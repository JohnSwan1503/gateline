//! Groups that have ended: the scheduler finishes whoever is left of them and forgets them, or
//! tries again one whose leader went away.

use super::{
    Core,
    each_member,
};
use crate::{
    acquire::offer,
    pool::{
        DIRECT,
        DONE,
        LEADER_LOST,
        LED,
        Notifier,
        complete,
        finish,
    },
};

impl<Req, Res> Core<Req, Res> {
    /// Groups completed by whoever ran them: finish the members, forget the group, free its
    /// index.
    ///
    /// A group is retired on its own side's word only: one a caller leads when the entry is
    /// marked [`LED`], as its leader's completion is, and one a runner was handed when it is
    /// not. An entry from the other side is a runner's `complete` of a dispatch it was never
    /// handed: a bug, but one safe code can write, and acting on it would finish members whose
    /// payloads their leader may hold lent, and free them under it. It is dropped.
    ///
    /// A tick takes the stack once, and what ends while it goes through that waits for the next
    /// tick, which whoever put it there notifies the scheduler for: a second look at the top is
    /// a second claim on the line every pusher writes, and sixteen tasks submitting to four
    /// slots read 689 ns a request with it against 663 without. All but what the tick puts
    /// there itself, a lost group it ends with nobody left to lead it: for that it takes the
    /// stack again, so a tick retires what it finds lost.
    pub(super) fn retire(&mut self) {
        while self.retire_taken() {}
    }

    /// Take the stack and retire what is on it. Returns whether this ended a group itself, and
    /// so put one there.
    fn retire_taken(&mut self) -> bool {
        self.retired.take_all();
        let mut ended = false;
        // Bare group indices, with no generation: a group's index cannot be claimed again before it
        // is popped here, since only the scheduler frees group indices, and only after this.
        while let Some(entry) = self.retired.pop() {
            // A direct dispatch the scheduler adopted is named by its leader, since whoever
            // ends it was never told its group.
            let direct = entry & DIRECT != 0;
            let mut group = if direct {
                core::mem::take(&mut self.adopted[usize::from(entry as u16)])
            } else {
                entry as u16
            };
            if entry & LEADER_LOST != 0 {
                if direct && group == 0 {
                    // A flight lost after somebody joined: it has no group until now.
                    group = self.adopt_lost(entry as u16);
                }
                ended |= self.retry_lost(group);
                continue;
            }
            let led = entry & LED != 0;
            let Some(done) = self.groups[group as usize].take_if(|info| info.caller_runs == led)
            else {
                continue;
            };
            probe!(Retired);
            if direct {
                // What a runner's or a leader's completion does for a group it can name: the
                // group closed and over, and its slot and its weight back.
                let word = self.shared.groups.get(group);
                word.close();
                let weight = word.finish().weight();
                let sent = done.sent.expect("adopted in flight");
                self.shared.slots.release(sent.slot);
                self.shared.status.release(weight);
            }
            debug_assert!(
                !done.flight,
                "a flight's group is forgotten as it is dispatched"
            );
            // Whoever the group left with: its runner finished them, if it says so, and their
            // links are not to be read. Then whoever joined after it left such a runner.
            if entry & DONE == 0 {
                let last = match (done.late, done.sent) {
                    (0, _) | (_, None) => done.last,
                    (_, Some(sent)) => sent.last,
                };
                each_member(&self.shared, done.leader, last, |member| {
                    finish(&self.shared, member);
                });
            }
            if done.late != 0 {
                each_member(&self.shared, done.late, done.last, |member| {
                    finish(&self.shared, member);
                });
            }
            if done.exclusive {
                self.exclusive = None;
            }
            if done.key != 0 && self.open.remove(done.key, group) {
                self.shared.flights.unreserve(done.key);
            }
            self.shared.groups.release_alone(group);
        }
        ended
    }

    /// The caller leading `group` went away before finishing it. If the policy retries the
    /// leader's profile, grant the group, slot and all, to the next member in the group whose
    /// caller runs its own work and has not gone: one swap on its grant word, which a member
    /// giving up at that instant finds, and loses the group again. Otherwise, or with nobody to
    /// lead it, complete it, so its members read what the leader left them, and the slot comes
    /// back. Returns whether it completed it.
    fn retry_lost(&mut self, group: u16) -> bool {
        let Some(info) = self.groups[group as usize].as_ref() else {
            return false;
        };
        let Some(mut dispatch) = info.sent else {
            return false;
        };
        let (head, last) = (info.leader, info.last);
        // Followers that joined in flight are in the group too.
        dispatch.last = last;
        let shared = &self.shared;
        let profile = shared.requests.get(head).word().load().profile();
        if (self.policy.on_leader_lost)(profile) == crate::policy::LeaderLost::Retry {
            let mut member = head;
            loop {
                let node = shared.requests.get(member);
                // Read before the grant: a member that takes it and finishes may free the link.
                let next = node.next();
                if offer(node, &dispatch) {
                    probe!(WakeGrant);
                    node.wake();
                    return false;
                }
                if member == last {
                    break;
                }
                member = next;
            }
        }
        complete(shared, &dispatch, Notifier::Waits);
        true
    }
}

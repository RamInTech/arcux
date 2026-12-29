//! Keeping a region's Raft group at the voter set PD wants.
//!
//! A region starts with the nodes registered when it was created, which may be just one. As nodes
//! register, PD adds them to the region's `desired` set. When a voter is lost, PD puts a spare node
//! in its place there. The leader follows, one change at a time:
//!
//! ```text
//!   joining node                 region leader
//!   ────────────                 ─────────────
//!   hosts a blank replica   →    AddLearner(n)   (no quorum weight: writes keep flowing)
//!   catches up (append /         wait until peer_caught_up(n)
//!     snapshot)             →    AddNode(n)      (promote: n is already warm)
//!                                RemoveNode(d)   (only now: the lost voter n replaces)
//! ```
//!
//! Learner first, because a cold voter grows the quorum and stalls writes until it catches up.
//! Removal last, so the group never has fewer live copies than before.
//!
//! [`next_step`] works from the group's current membership, so an interrupted sequence just
//! resumes.

use arcux_raft::ConfChange;

/// The next membership change that moves `voters` toward `desired`. `None` if there is nothing to
/// do, or a learner is still catching up.
///
/// Plans one change at a time, lowest node id first, because Raft refuses a second change while one
/// is uncommitted.
///
/// A voter is removed only if the leader does not hear from it either. PD may have lost touch with a
/// node that still replicates.
pub fn next_step(
    voters: &[u64],
    learners: &[u64],
    desired: &[u64],
    caught_up: impl Fn(u64) -> bool,
    silent: impl Fn(u64) -> bool,
) -> Option<ConfChange> {
    if desired.is_empty() {
        return None;
    }
    let mut missing: Vec<u64> = desired.iter().copied().filter(|id| !voters.contains(id)).collect();
    missing.sort_unstable();
    let Some(&next) = missing.first() else {
        let unwanted = |id: &&u64| !desired.contains(id);
        let lost = voters.iter().filter(unwanted).find(|id| silent(**id));
        // A learner is unwanted if PD changed its mind while it was catching up.
        return lost.or(learners.iter().find(unwanted)).map(|id| ConfChange::RemoveNode(*id));
    };
    if !learners.contains(&next) {
        Some(ConfChange::AddLearner(next))
    } else if caught_up(next) {
        Some(ConfChange::AddNode(next))
    } else {
        None
    }
}

/// A log note for a region with fewer voters than PD wants, or `None` if it has enough.
///
/// The first node of a fresh cluster founds regions alone and elects itself. That is a valid 1-of-1
/// majority, but it holds the only copy of every write, so the log should say so.
///
/// `target` is PD's `--replicas`. It is needed because on a fresh cluster `desired` lists only this
/// node. 0 means PD did not say, and then only `desired` counts. A target below the current voter
/// count is not under-replication.
pub fn under_replicated_note(voters: &[u64], desired: &[u64], target: usize) -> Option<String> {
    let want = target.max(desired.len());
    if voters.len() >= want {
        return None;
    }
    let mut missing: Vec<u64> = desired.iter().copied().filter(|id| !voters.contains(id)).collect();
    missing.sort_unstable();
    let waiting = match missing.as_slice() {
        // PD cannot name nodes that have not registered, only count them.
        [] => format!("waiting for {} more node(s) to register", want - voters.len()),
        ids => format!(
            "waiting for node{} {} to register",
            if ids.len() == 1 { "" } else { "s" },
            ids.iter().map(u64::to_string).collect::<Vec<_>>().join(", ")
        ),
    };
    Some(format!("{} of {want} voters — no redundancy yet; {waiting}", voters.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PD lists only this node as desired, so just the target shows the region should have three.
    #[test]
    fn founding_alone_on_a_fresh_cluster_counts_against_the_target() {
        let note = under_replicated_note(&[1], &[1], 3).expect("under-replicated");
        assert_eq!(note, "1 of 3 voters — no redundancy yet; waiting for 2 more node(s) to register");
    }

    #[test]
    fn known_nodes_are_named() {
        let note = under_replicated_note(&[1], &[1, 2, 3], 3).expect("under-replicated");
        assert_eq!(note, "1 of 3 voters — no redundancy yet; waiting for nodes 2, 3 to register");
    }

    #[test]
    fn a_partly_grown_region_names_only_what_is_still_missing() {
        let note = under_replicated_note(&[1, 2], &[1, 2, 3], 3).expect("under-replicated");
        assert_eq!(note, "2 of 3 voters — no redundancy yet; waiting for node 3 to register");
    }

    #[test]
    fn a_full_region_says_nothing() {
        assert_eq!(under_replicated_note(&[1, 2, 3], &[1, 2, 3], 3), None);
        // `--replicas 1`: one voter is what was asked for.
        assert_eq!(under_replicated_note(&[1], &[1], 1), None);
        // A target lowered below the current voter count.
        assert_eq!(under_replicated_note(&[1, 2, 3], &[1, 2, 3], 2), None);
    }

    /// Without a target from PD, `desired` is the only evidence.
    #[test]
    fn no_target_falls_back_to_the_desired_set() {
        assert_eq!(under_replicated_note(&[1], &[1], 0), None, "no evidence of a bigger cluster");
        let note = under_replicated_note(&[1], &[1, 2], 0).expect("under-replicated");
        assert_eq!(note, "1 of 2 voters — no redundancy yet; waiting for node 2 to register");
    }

    /// `next_step` when no voter is silent.
    fn step(voters: &[u64], learners: &[u64], desired: &[u64], caught_up: bool) -> Option<ConfChange> {
        next_step(voters, learners, desired, |_| caught_up, |_| false)
    }

    #[test]
    fn a_new_node_is_added_as_a_learner_first() {
        assert_eq!(step(&[1], &[], &[1, 2], false), Some(ConfChange::AddLearner(2)));
    }

    #[test]
    fn a_learner_is_promoted_only_once_caught_up() {
        assert_eq!(step(&[1], &[2], &[1, 2], false), None, "still catching up: wait");
        assert_eq!(step(&[1], &[2], &[1, 2], true), Some(ConfChange::AddNode(2)));
    }

    #[test]
    fn nothing_to_do_when_every_desired_node_is_a_voter() {
        assert_eq!(step(&[1, 2, 3], &[], &[1, 2, 3], true), None);
        assert_eq!(step(&[1, 2, 3], &[4], &[], true), None, "PD has not said");
    }

    #[test]
    fn the_lowest_missing_node_goes_first() {
        assert_eq!(step(&[1], &[], &[1, 3, 2], true), Some(ConfChange::AddLearner(2)));
    }

    #[test]
    fn a_lost_voter_goes_only_after_its_replacement_votes() {
        let next = |voters: &[u64], learners: &[u64], caught_up: bool| {
            next_step(voters, learners, &[1, 2, 4], |_| caught_up, |id| id == 3)
        };
        assert_eq!(next(&[1, 2, 3], &[], false), Some(ConfChange::AddLearner(4)));
        assert_eq!(next(&[1, 2, 3], &[4], false), None);
        assert_eq!(next(&[1, 2, 3], &[4], true), Some(ConfChange::AddNode(4)));
        assert_eq!(next(&[1, 2, 3, 4], &[], true), Some(ConfChange::RemoveNode(3)));
        assert_eq!(next(&[1, 2, 4], &[], true), None);
    }

    #[test]
    fn a_voter_the_leader_still_hears_is_never_removed() {
        assert_eq!(step(&[1, 2, 3, 4], &[], &[1, 2, 4], true), None);
    }

    #[test]
    fn a_learner_pd_no_longer_wants_is_dropped() {
        assert_eq!(step(&[1, 2, 3], &[4], &[1, 2, 3], false), Some(ConfChange::RemoveNode(4)));
    }
}

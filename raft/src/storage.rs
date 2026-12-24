//! Raft persistent state, behind a trait.
//!
//! Raft is safe only if state is durable before the node acts on it: the vote before replying to
//! `RequestVote`, entries before replying to `AppendEntries`. The core makes these calls in the
//! right order; a real implementation must `fsync` inside them.

use crate::message::{Entry, HardState};

/// The state machine's committed state through `last_included_index`, with the membership as of
/// that index (`conf_state` holds the voters). `data` is opaque to the core. The log keeps only
/// entries above the snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub conf_state: Vec<u64>,
    pub learners: Vec<u64>,
    pub data: Vec<u8>,
}

/// Durable Raft state. The log is contiguous from [`first_index`](Storage::first_index), and
/// indices are absolute: compaction does not renumber entries.
pub trait Storage {
    /// The last persisted `HardState`; term 0 and no vote for a fresh node.
    fn hard_state(&self) -> HardState;
    /// Record term and vote. Must be durable before returning.
    fn save_hard_state(&mut self, hs: HardState);

    /// Index of the last log entry, or the snapshot index (`0` if neither exists).
    fn last_index(&self) -> u64;
    /// Term of the entry at `index`. Index 0 returns `Some(0)`, and the snapshot boundary returns
    /// the snapshot's term. `None` if the index is compacted away or past the end.
    fn term(&self, index: u64) -> Option<u64>;
    /// Entries in the inclusive range `[low, high]`, clamped to what the log still holds.
    fn entries(&self, low: u64, high: u64) -> Vec<Entry>;

    /// Append contiguous entries, starting at `last_index() + 1`. They need not be durable until
    /// [`sync`](Storage::sync) returns.
    fn append_unsynced(&mut self, entries: &[Entry]);
    /// Make every appended entry durable before returning.
    fn sync(&mut self);
    /// Append entries that are durable on return.
    fn append(&mut self, entries: &[Entry]) {
        self.append_unsynced(entries);
        self.sync();
    }
    /// Delete every entry with `index >= from`, to resolve a log conflict.
    fn truncate_suffix(&mut self, from: u64);

    // --- snapshots / log compaction ---

    /// The stored snapshot, or `None` if never compacted.
    fn snapshot(&self) -> Option<Snapshot>;
    /// The first index the log can hold: snapshot index + 1, or 1.
    fn first_index(&self) -> u64;
    /// Store a snapshot of state the caller has already applied through `index`, with the
    /// membership as of that index, and discard entries at or below it. Must be durable before
    /// returning.
    fn compact(&mut self, index: u64, term: u64, conf_state: Vec<u64>, learners: Vec<u64>, data: Vec<u8>);
    /// Adopt a snapshot received from the leader and drop the whole log. Must be durable before
    /// returning.
    fn apply_snapshot(&mut self, snap: Snapshot);
}

/// In-memory [`Storage`] for tests. Cloning it and building a new node simulates a restart.
#[derive(Clone, Debug, Default)]
pub struct MemStorage {
    hard: HardState,
    /// Entries strictly above `base()`; `log[i]` has absolute index `base() + i + 1`.
    log: Vec<Entry>,
    snap: Option<Snapshot>,
}

impl MemStorage {
    pub fn new() -> Self {
        Self::default()
    }

    /// The snapshot's `last_included_index`, or 0 if never compacted.
    fn base(&self) -> u64 {
        self.snap.as_ref().map(|s| s.last_included_index).unwrap_or(0)
    }
}

impl Storage for MemStorage {
    fn hard_state(&self) -> HardState {
        self.hard
    }

    fn save_hard_state(&mut self, hs: HardState) {
        self.hard = hs;
    }

    fn last_index(&self) -> u64 {
        self.log.last().map(|e| e.index).unwrap_or_else(|| self.base())
    }

    fn term(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        let base = self.base();
        if index == base {
            return self.snap.as_ref().map(|s| s.last_included_term);
        }
        if index < base {
            return None; // compacted away
        }
        self.log.get((index - base - 1) as usize).map(|e| e.term)
    }

    fn entries(&self, low: u64, high: u64) -> Vec<Entry> {
        let base = self.base();
        let low = low.max(base + 1);
        if low > high {
            return Vec::new();
        }
        let lo = (low - base - 1) as usize;
        let hi = ((high - base) as usize).min(self.log.len());
        if lo >= hi {
            return Vec::new();
        }
        self.log[lo..hi].to_vec()
    }

    fn append_unsynced(&mut self, entries: &[Entry]) {
        for e in entries {
            debug_assert_eq!(
                e.index,
                self.last_index() + 1,
                "Storage::append requires contiguous indices"
            );
            self.log.push(e.clone());
        }
    }

    fn sync(&mut self) {}

    fn truncate_suffix(&mut self, from: u64) {
        let base = self.base();
        if from <= base + 1 {
            self.log.clear();
        } else {
            self.log.truncate((from - base - 1) as usize);
        }
    }

    fn snapshot(&self) -> Option<Snapshot> {
        self.snap.clone()
    }

    fn first_index(&self) -> u64 {
        self.base() + 1
    }

    fn compact(&mut self, index: u64, term: u64, conf_state: Vec<u64>, learners: Vec<u64>, data: Vec<u8>) {
        let base = self.base();
        if index <= base {
            return; // already compacted this far
        }
        let drop = ((index - base) as usize).min(self.log.len());
        self.log.drain(0..drop);
        self.snap = Some(Snapshot {
            last_included_index: index,
            last_included_term: term,
            conf_state,
            learners,
            data,
        });
    }

    fn apply_snapshot(&mut self, snap: Snapshot) {
        self.log.clear();
        self.snap = Some(snap);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ent(term: u64, index: u64) -> Entry {
        Entry::normal(term, index, vec![index as u8])
    }

    fn seed(count: u64) -> MemStorage {
        let mut s = MemStorage::new();
        s.append(&(1..=count).map(|i| ent(1, i)).collect::<Vec<_>>());
        s
    }

    #[test]
    fn compact_drops_prefix_and_keeps_offset_math() {
        let mut s = seed(5);
        assert_eq!(s.first_index(), 1);
        assert_eq!(s.last_index(), 5);

        s.compact(3, 1, vec![1, 2, 3], vec![9], b"snap@3".to_vec());

        assert_eq!(s.first_index(), 4);
        assert_eq!(s.last_index(), 5);
        assert_eq!(s.term(3), Some(1)); // snapshot boundary
        assert_eq!(s.term(2), None); // compacted away
        assert_eq!(s.term(4), Some(1));
        assert_eq!(s.term(0), Some(0));

        assert_eq!(s.entries(1, 5), vec![ent(1, 4), ent(1, 5)]);
        assert_eq!(s.entries(4, 5), vec![ent(1, 4), ent(1, 5)]);

        let snap = s.snapshot().unwrap();
        assert_eq!(snap.last_included_index, 3);
        assert_eq!(snap.last_included_term, 1);
        assert_eq!(snap.conf_state, vec![1, 2, 3]);
        assert_eq!(snap.learners, vec![9], "the learner set rides in the snapshot");
        assert_eq!(snap.data, b"snap@3");
    }

    #[test]
    fn append_after_compaction_continues_at_absolute_index() {
        let mut s = seed(5);
        s.compact(5, 1, vec![], vec![], b"snap@5".to_vec());
        assert_eq!(s.first_index(), 6);
        assert_eq!(s.last_index(), 5);

        s.append(&[ent(2, 6), ent(2, 7)]);
        assert_eq!(s.last_index(), 7);
        assert_eq!(s.term(6), Some(2));
        assert_eq!(s.term(5), Some(1));
        assert_eq!(s.entries(6, 7), vec![ent(2, 6), ent(2, 7)]);
    }

    #[test]
    fn compact_is_idempotent_and_ignores_stale_index() {
        let mut s = seed(5);
        s.compact(3, 1, vec![], vec![], b"a".to_vec());
        s.compact(2, 1, vec![], vec![], b"stale".to_vec()); // below the current snapshot: ignored
        assert_eq!(s.first_index(), 4);
        assert_eq!(s.snapshot().unwrap().data, b"a");
    }

    #[test]
    fn truncate_suffix_after_compaction() {
        let mut s = seed(6);
        s.compact(3, 1, vec![], vec![], b"snap".to_vec());
        s.truncate_suffix(5);
        assert_eq!(s.last_index(), 4);
        assert_eq!(s.entries(4, 6), vec![ent(1, 4)]);

        s.truncate_suffix(4);
        assert_eq!(s.last_index(), 3);
        assert!(s.entries(4, 6).is_empty());
    }

    #[test]
    fn apply_snapshot_supersedes_the_log() {
        let mut s = seed(5);
        s.apply_snapshot(Snapshot {
            last_included_index: 10,
            last_included_term: 4,
            conf_state: vec![1, 2, 3],
            learners: vec![],
            data: b"installed".to_vec(),
        });
        assert_eq!(s.first_index(), 11);
        assert_eq!(s.last_index(), 10);
        assert_eq!(s.term(10), Some(4));
        assert_eq!(s.term(5), None);
        assert!(s.entries(1, 10).is_empty());

        s.append(&[ent(4, 11)]);
        assert_eq!(s.last_index(), 11);
        assert_eq!(s.entries(11, 11), vec![ent(4, 11)]);
    }
}

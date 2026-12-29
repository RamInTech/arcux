//! In-flight fast-path writes on a leader, which reads must sometimes wait for.
//!
//! A CP `put` takes `commit_ts = C` and proposes an already committed write, with no lock. Until it
//! applies, a transaction with `start_ts = R > C` can read the key and miss the write. If it then
//! writes the key, Percolator only looks for commits `>= R`, finds none, and silently overwrites
//! the put.
//!
//! So the leader records each fast-path write until it resolves, and a read at `read_ts >= C`
//! waits. Memory on the leader is enough: a new leader applies every entry from earlier terms
//! before it serves a read.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Keys with an unresolved fast-path write, each with its timestamps. A key can have several.
#[derive(Default)]
pub struct InFlight {
    keys: Mutex<BTreeMap<Vec<u8>, Vec<u64>>>,
}

impl InFlight {
    pub fn new() -> Arc<InFlight> {
        Arc::new(InFlight::default())
    }

    /// Record a write to `key` that will commit at or after `ts`. Dropping the guard clears the
    /// record, whatever the outcome.
    pub fn register(self: &Arc<Self>, key: Vec<u8>, ts: u64) -> InFlightGuard {
        self.keys.lock().expect("in-flight poisoned").entry(key.clone()).or_default().push(ts);
        InFlightGuard { owner: self.clone(), key, ts }
    }

    /// Whether a write in flight in `[start, end)` may commit at or below `read_ts`, so the read
    /// must wait for it. An empty `end` means the end of the keyspace.
    pub fn blocks_read(&self, start: &[u8], end: &[u8], read_ts: u64) -> bool {
        let keys = self.keys.lock().expect("in-flight poisoned");
        keys.range(start.to_vec()..)
            .take_while(|(k, _)| end.is_empty() || k.as_slice() < end)
            .any(|(_, tss)| tss.iter().any(|ts| *ts <= read_ts))
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.keys.lock().unwrap().len()
    }
}

/// Clears its in-flight record when dropped.
pub struct InFlightGuard {
    owner: Arc<InFlight>,
    key: Vec<u8>,
    ts: u64,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut keys = self.owner.keys.lock().expect("in-flight poisoned");
        if let Some(tss) = keys.get_mut(&self.key) {
            if let Some(i) = tss.iter().position(|ts| *ts == self.ts) {
                tss.remove(i);
            }
            if tss.is_empty() {
                keys.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_at_or_after_the_pending_commit_waits_for_it() {
        let f = InFlight::new();
        let _g = f.register(b"k".to_vec(), 100);
        assert!(f.blocks_read(b"k", b"l", 100), "a read exactly at the commit must see it");
        assert!(f.blocks_read(b"k", b"l", 101));
        assert!(!f.blocks_read(b"k", b"l", 99), "a read below it never included this write");
        assert!(!f.blocks_read(b"a", b"b", 200), "another key's write is irrelevant");
    }

    #[test]
    fn a_scan_sees_any_pending_write_inside_its_range() {
        let f = InFlight::new();
        let _g = f.register(b"m".to_vec(), 50);
        assert!(f.blocks_read(b"a", b"z", 60), "inside the range");
        assert!(f.blocks_read(b"a", b"", 60), "an empty end means the rest of the keyspace");
        assert!(!f.blocks_read(b"n", b"z", 60), "starts after it");
        assert!(!f.blocks_read(b"a", b"m", 60), "ends at it — the range is half-open");
    }

    #[test]
    fn the_record_clears_however_the_write_ends() {
        let f = InFlight::new();
        {
            let _g = f.register(b"k".to_vec(), 7);
            assert_eq!(f.len(), 1);
        }
        assert_eq!(f.len(), 0, "dropped on success, failure, or a step-down alike");
        assert!(!f.blocks_read(b"k", b"l", 9));
    }

    #[test]
    fn two_writes_on_one_key_clear_independently() {
        let f = InFlight::new();
        let g1 = f.register(b"k".to_vec(), 10);
        let _g2 = f.register(b"k".to_vec(), 20);
        drop(g1);
        assert!(!f.blocks_read(b"k", b"l", 15), "the first is gone");
        assert!(f.blocks_read(b"k", b"l", 25), "the second still stands");
    }
}

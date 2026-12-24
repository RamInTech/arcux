//! In-memory write buffer: one concurrent skiplist per column family.

use std::ops::Bound;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crossbeam_skiplist::SkipMap;

use crate::batch::{WriteBatch, WriteOp};
use crate::keys::Cf;

/// A stored value. `Delete` is a tombstone: it shadows older entries in lower levels, which an
/// absent key does not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemValue {
    Put(Vec<u8>),
    Delete,
}

const MV_PUT: u8 = 0;
const MV_DELETE: u8 = 1;

impl MemValue {
    /// The value, or `None` for a tombstone.
    #[inline]
    pub fn into_present(self) -> Option<Vec<u8>> {
        match self {
            MemValue::Put(v) => Some(v),
            MemValue::Delete => None,
        }
    }

    /// The tagged encoding used for SSTable values.
    pub fn encode(&self) -> Vec<u8> {
        match self {
            MemValue::Put(v) => {
                let mut out = Vec::with_capacity(1 + v.len());
                out.push(MV_PUT);
                out.extend_from_slice(v);
                out
            }
            MemValue::Delete => vec![MV_DELETE],
        }
    }

    pub fn decode(bytes: &[u8]) -> Option<MemValue> {
        match bytes.split_first() {
            Some((&MV_PUT, rest)) => Some(MemValue::Put(rest.to_vec())),
            Some((&MV_DELETE, _)) => Some(MemValue::Delete),
            _ => None,
        }
    }
}

pub struct Memtable {
    cfs: [SkipMap<Vec<u8>, MemValue>; 3],
    size: AtomicUsize,
    max_seq: AtomicU64,
}

impl Memtable {
    pub fn new() -> Memtable {
        Memtable {
            cfs: std::array::from_fn(|_| SkipMap::new()),
            size: AtomicUsize::new(0),
            max_seq: AtomicU64::new(0),
        }
    }

    #[inline]
    fn cf(&self, cf: Cf) -> &SkipMap<Vec<u8>, MemValue> {
        &self.cfs[cf as usize]
    }

    /// Apply a batch at log sequence `seq`. Readers can see it half-applied unless the caller
    /// excludes them (the engine uses its read gate).
    pub fn apply(&self, seq: u64, batch: &WriteBatch) {
        let mut added = 0usize;
        for op in &batch.ops {
            let map = self.cf(op.cf());
            match op {
                WriteOp::Put { key, value, .. } => {
                    added += key.len() + value.len() + 24;
                    map.insert(key.clone(), MemValue::Put(value.clone()));
                }
                WriteOp::Delete { key, .. } => {
                    added += key.len() + 24;
                    map.insert(key.clone(), MemValue::Delete);
                }
            }
        }
        self.size.fetch_add(added, Ordering::Relaxed);
        self.max_seq.fetch_max(seq, Ordering::Relaxed);
    }

    /// Exact lookup. `Some(Delete)` is authoritative and shadows lower levels. `None` means this
    /// memtable knows nothing about the key.
    pub fn get_cf(&self, cf: Cf, key: &[u8]) -> Option<MemValue> {
        self.cf(cf).get(key).map(|e| e.value().clone())
    }

    /// The smallest key `>= from` in `cf`. Timestamps are encoded descending, so seeking to
    /// `encode_data_key(user, read_ts)` finds the newest version at or before `read_ts`.
    pub fn seek_cf(&self, cf: Cf, from: &[u8]) -> Option<(Vec<u8>, MemValue)> {
        self.cf(cf)
            .lower_bound(Bound::Included(from))
            .map(|e| (e.key().clone(), e.value().clone()))
    }

    /// The entries of `cf` in `[start, end)`; an empty `end` is unbounded.
    pub fn range_cf<'a>(
        &'a self,
        cf: Cf,
        start: &'a [u8],
        end: &'a [u8],
    ) -> impl Iterator<Item = (Vec<u8>, MemValue)> + 'a {
        self.cf(cf)
            .range::<[u8], _>((Bound::Included(start), Bound::Unbounded))
            .take_while(move |e| end.is_empty() || e.key().as_slice() < end)
            .map(|e| (e.key().clone(), e.value().clone()))
    }

    /// Every entry of `cf` in key order.
    pub fn iter_cf(&self, cf: Cf) -> impl Iterator<Item = (Vec<u8>, MemValue)> + '_ {
        self.cf(cf).iter().map(|e| (e.key().clone(), e.value().clone()))
    }

    pub fn approx_size(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }
    pub fn max_seq(&self) -> u64 {
        self.max_seq.load(Ordering::Relaxed)
    }
    pub fn is_empty(&self) -> bool {
        self.size.load(Ordering::Relaxed) == 0
    }
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_get_seek() {
        let m = Memtable::new();
        let mut b = WriteBatch::new();
        b.put(Cf::Default, b"a".to_vec(), b"1".to_vec());
        b.put(Cf::Default, b"c".to_vec(), b"3".to_vec());
        b.delete(Cf::Lock, b"x".to_vec());
        m.apply(5, &b);

        assert_eq!(m.get_cf(Cf::Default, b"a"), Some(MemValue::Put(b"1".to_vec())));
        assert_eq!(m.get_cf(Cf::Lock, b"x"), Some(MemValue::Delete));
        assert_eq!(m.get_cf(Cf::Default, b"missing"), None);
        assert_eq!(m.max_seq(), 5);

        assert_eq!(m.seek_cf(Cf::Default, b"b"), Some((b"c".to_vec(), MemValue::Put(b"3".to_vec()))));
        assert_eq!(m.seek_cf(Cf::Default, b"z"), None);
    }

    #[test]
    fn later_write_overwrites() {
        let m = Memtable::new();
        let mut b = WriteBatch::new();
        b.put(Cf::Default, b"k".to_vec(), b"old".to_vec());
        m.apply(1, &b);
        let mut b2 = WriteBatch::new();
        b2.put(Cf::Default, b"k".to_vec(), b"new".to_vec());
        m.apply(2, &b2);
        assert_eq!(m.get_cf(Cf::Default, b"k"), Some(MemValue::Put(b"new".to_vec())));
    }
}

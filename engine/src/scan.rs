//! Range iteration over all LSM levels, and MVCC scans on top of it.

use std::collections::BTreeMap;

use crate::batch::{WriteBatch, WriteOp};
use crate::db::Engine;
use crate::error::{Error, Result};
use crate::keys::{decode_data_key, decode_write_value, encode_data_key, lower_bound, Cf, Lock, Value};

pub struct MergeIter<'a> {
    engine: &'a Engine,
    cf: Cf,
    cursor: Option<Vec<u8>>,
    end: Vec<u8>,
}

impl Iterator for MergeIter<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let from = self.cursor.take()?;
        match self.engine.seek_cf_raw(self.cf, &from, &self.end) {
            Ok(Some((key, value))) => {
                let mut next = key.clone();
                next.push(0);
                self.cursor = Some(next);
                Some(Ok((key, value)))
            }
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

/// `(key, commit_ts, value, is_delete)`.
pub type VersionedKv = (Vec<u8>, u64, Vec<u8>, bool);

impl Engine {
    /// Every live entry in `[from, end)`; an empty `end` is unbounded.
    pub fn iter_cf(&self, cf: Cf, from: &[u8], end: &[u8]) -> MergeIter<'_> {
        MergeIter { engine: self, cf, cursor: Some(from.to_vec()), end: end.to_vec() }
    }

    /// The `(user_key, value)` pairs in `[start, end)` visible at `read_ts`, in key order. An empty
    /// `end` is unbounded and `limit` 0 is unlimited.
    ///
    /// With `resolve`, locks are resolved. A key that stays locked fails the scan with
    /// `KeyIsLocked`, unless `limit` rows come before it.
    pub fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: u64,
        limit: usize,
        resolve: bool,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        let mut from = start.to_vec();
        loop {
            // With a limit, stop at the last key that could be needed: every finished lock left a
            // tombstone, so checking the whole range for locks is slow.
            let last = match limit.checked_sub(out.len() + 1) {
                Some(more) => self.newest_versions(&from, end).nth(more).transpose()?,
                None => None,
            };
            let part_end = match &last {
                Some((key, ..)) => [key.as_slice(), &[0]].concat(), // just after `key`
                None => end.to_vec(),
            };

            // Check locks before reading: one added later commits after `read_ts`, so it cannot
            // affect this scan.
            let blocked = self.first_unresolved_lock(&from, &part_end, read_ts, resolve)?;
            for entry in self.newest_versions(&from, &part_end) {
                let (user_key, _commit_ts, _start_ts) = entry?;
                if blocked.as_ref().is_some_and(|b| user_key >= *b) {
                    break;
                }
                if let Some(value) = self.read_committed(&user_key, read_ts)? {
                    out.push((user_key, value));
                    if out.len() == limit {
                        return Ok(out);
                    }
                }
            }
            if let Some(key) = blocked {
                return Err(Error::KeyIsLocked(format!("scan blocked at {key:?}")));
            }
            if last.is_none() {
                return Ok(out);
            }
            from = part_end; // some keys had no value at `read_ts`, so more are needed
        }
    }

    fn first_unresolved_lock(
        &self,
        start: &[u8],
        end: &[u8],
        read_ts: u64,
        resolve: bool,
    ) -> Result<Option<Vec<u8>>> {
        let mut from = start.to_vec();
        loop {
            match self.first_lock(&from, end, read_ts)? {
                Some((key, lock)) if resolve => match self.resolve_lock(&key, &lock, read_ts) {
                    Ok(()) => from = key,
                    Err(Error::KeyIsLocked(_)) => return Ok(Some(key)),
                    Err(e) => return Err(e),
                },
                lock => return Ok(lock.map(|(key, _)| key)),
            }
        }
    }

    pub fn first_lock(&self, start: &[u8], end: &[u8], read_ts: u64) -> Result<Option<(Vec<u8>, Lock)>> {
        for entry in self.iter_cf(Cf::Lock, start, end) {
            let (key, value) = entry?;
            let lock = Lock::decode(&value).ok_or_else(|| Error::corruption("lock decode"))?;
            if lock.start_ts <= read_ts {
                return Ok(Some((key, lock)));
            }
        }
        Ok(None)
    }

    /// The latest version of each key in `[start, end)`, tombstones included, because a delete can
    /// win last-writer-wins too.
    pub fn scan_versions(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Vec<VersionedKv>> {
        let mut out = Vec::new();
        for entry in self.newest_versions(start, end) {
            let (user_key, commit_ts, start_ts) = entry?;
            let Some(vb) = self.get_cf_raw(Cf::Default, &encode_data_key(&user_key, start_ts))? else {
                continue; // commit record without data; should not happen
            };
            let (value, is_delete) = match Value::decode(&vb) {
                Some(Value::Put(v)) => (v, false),
                Some(Value::Delete) => (Vec::new(), true),
                None => continue,
            };
            out.push((user_key, commit_ts, value, is_delete));
            if limit != 0 && out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// `(key, commit_ts, start_ts)` of each key's newest commit in `[start, end)`.
    fn newest_versions(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> impl Iterator<Item = Result<(Vec<u8>, u64, u64)>> + '_ {
        let end = if end.is_empty() { Vec::new() } else { lower_bound(Cf::Write, end) };
        let mut last: Option<Vec<u8>> = None;
        self.iter_cf(Cf::Write, &lower_bound(Cf::Write, start), &end)
            .map(|entry| {
                let (wkey, wval) = entry?;
                let (key, commit_ts) =
                    decode_data_key(&wkey).ok_or_else(|| Error::corruption("write-cf key decode"))?;
                let start_ts =
                    decode_write_value(&wval).ok_or_else(|| Error::corruption("write-cf value"))?;
                Ok((key, commit_ts, start_ts))
            })
            .filter(move |entry| match entry {
                Ok((key, _, _)) if last.as_ref() == Some(key) => false,
                Ok((key, _, _)) => {
                    last = Some(key.clone());
                    true
                }
                Err(_) => true,
            })
    }

    /// Everything stored for the keys in `[start, end)`, locks included, as puts. Nothing may write
    /// to the range meanwhile.
    pub fn dump_range(&self, start: &[u8], end: &[u8]) -> Result<WriteBatch> {
        let mut dump = WriteBatch::new();
        for cf in Cf::ALL {
            let end = if end.is_empty() { Vec::new() } else { lower_bound(cf, end) };
            for (key, value) in self.range_cf_raw(cf, &lower_bound(cf, start), &end)? {
                dump.put(cf, key, value);
            }
        }
        Ok(dump)
    }

    /// Make the stored state of `[start, end)` equal to `dump`, in one atomic batch. Nothing else
    /// may write to the range meanwhile.
    pub fn replace_range(&self, start: &[u8], end: &[u8], dump: WriteBatch) -> Result<()> {
        let mut existing: BTreeMap<(u8, Vec<u8>), WriteOp> = BTreeMap::new();
        for op in self.dump_range(start, end)?.ops {
            existing.insert((op.cf() as u8, op.key().to_vec()), op);
        }
        let mut diff = WriteBatch::new();
        for op in dump.ops {
            if existing.remove(&(op.cf() as u8, op.key().to_vec())).as_ref() != Some(&op) {
                diff.ops.push(op);
            }
        }
        for op in existing.into_values() {
            diff.delete(op.cf(), op.key());
        }
        self.write(diff)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::db::Engine;
    use crate::options::Options;
    use crate::percolator::{Mutation, Transaction};

    fn open() -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(Options::new(dir.path())).unwrap();
        (dir, e)
    }

    fn put(e: &Engine, key: &[u8], value: &[u8], start_ts: u64, commit_ts: u64) {
        let txn = Transaction::new(e, start_ts, vec![Mutation::put(key.to_vec(), value.to_vec())]).unwrap();
        txn.prewrite(commit_ts + 1_000_000).unwrap();
        txn.commit(commit_ts).unwrap();
    }

    fn del(e: &Engine, key: &[u8], start_ts: u64, commit_ts: u64) {
        let txn = Transaction::new(e, start_ts, vec![Mutation::delete(key.to_vec())]).unwrap();
        txn.prewrite(commit_ts + 1_000_000).unwrap();
        txn.commit(commit_ts).unwrap();
    }

    fn keys(pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<Vec<u8>> {
        pairs.iter().map(|(k, _)| k.clone()).collect()
    }

    #[test]
    fn scans_a_range_in_key_order() {
        let (_d, e) = open();
        for (i, k) in [b"a", b"b", b"c", b"d"].iter().enumerate() {
            put(&e, *k, b"v", 10 + i as u64, 20 + i as u64);
        }
        let all = e.scan(b"", b"", 1000, 0, true).unwrap();
        assert_eq!(keys(&all), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);
        let mid = e.scan(b"b", b"d", 1000, 0, true).unwrap();
        assert_eq!(keys(&mid), vec![b"b".to_vec(), b"c".to_vec()]);
    }

    #[test]
    fn scan_sees_the_version_at_read_ts() {
        let (_d, e) = open();
        put(&e, b"k", b"v1", 10, 20);
        put(&e, b"k", b"v2", 30, 40);
        assert_eq!(e.scan(b"k", b"z", 25, 0, true).unwrap(), vec![(b"k".to_vec(), b"v1".to_vec())]);
        assert_eq!(e.scan(b"k", b"z", 45, 0, true).unwrap(), vec![(b"k".to_vec(), b"v2".to_vec())]);
        assert!(e.scan(b"k", b"z", 5, 0, true).unwrap().is_empty());
    }

    #[test]
    fn scan_skips_deleted_keys() {
        let (_d, e) = open();
        put(&e, b"a", b"1", 10, 20);
        put(&e, b"b", b"2", 10, 20);
        del(&e, b"a", 30, 40);
        let live = e.scan(b"", b"", 1000, 0, true).unwrap();
        assert_eq!(keys(&live), vec![b"b".to_vec()], "the deleted key drops out of the scan");
    }

    #[test]
    fn scan_respects_limit() {
        let (_d, e) = open();
        for k in [b"a", b"b", b"c", b"d"] {
            put(&e, k, b"v", 10, 20);
        }
        let two = e.scan(b"", b"", 1000, 2, true).unwrap();
        assert_eq!(keys(&two), vec![b"a".to_vec(), b"b".to_vec()]);
    }

    #[test]
    fn keys_that_are_prefixes_of_each_other_scan_in_order() {
        let (_d, e) = open();
        let sorted: Vec<&[u8]> = vec![
            b"", b"\x00", b"\x00\x00", b"\x00\x01", b"\x00\xff", b"\x01", b"k", b"k\x00",
            b"k\x00\xff", b"k\x01", b"k1", b"k10", b"k11", b"k2", b"\xff", b"\xff\x00", b"\xff\xff",
        ];
        for (i, k) in sorted.iter().rev().enumerate() {
            put(&e, k, b"old", 10 + i as u64, 40 + i as u64);
            put(&e, k, b"new", 100 + i as u64, 140 + i as u64);
        }

        assert_eq!(keys(&e.scan(b"", b"", 1000, 0, true).unwrap()), sorted);
        for (i, start) in sorted.iter().enumerate() {
            let first = e.scan(start, b"", 1000, 1, true).unwrap();
            assert_eq!(first, vec![(start.to_vec(), b"new".to_vec())], "limit 1 from {start:?}");
            for (j, end) in sorted.iter().enumerate().filter(|(_, end)| !end.is_empty()) {
                let want = sorted.get(i..j).unwrap_or(&[]);
                assert_eq!(keys(&e.scan(start, end, 1000, 0, true).unwrap()), want, "{start:?}..{end:?}");
                let versions = e.scan_versions(start, end, 0).unwrap();
                assert_eq!(versions.len(), want.len(), "versions in {start:?}..{end:?}");
            }
        }
    }

    #[test]
    fn scan_versions_exposes_timestamps_and_tombstones() {
        let (_d, e) = open();
        put(&e, b"a", b"1", 10, 20);
        put(&e, b"b", b"2", 10, 20);
        put(&e, b"b", b"2b", 30, 40);
        del(&e, b"a", 50, 60);

        let vs = e.scan_versions(b"", b"", 0).unwrap();
        assert_eq!(vs.len(), 2);
        assert_eq!(vs[0], (b"a".to_vec(), 60, Vec::new(), true), "a: newest is the tombstone @60");
        assert_eq!(vs[1], (b"b".to_vec(), 40, b"2b".to_vec(), false), "b: newest value @40");

        let only_b = e.scan_versions(b"b", b"", 0).unwrap();
        assert_eq!(only_b.len(), 1);
        assert_eq!(only_b[0].0, b"b".to_vec());
    }

    #[test]
    fn scan_merges_across_memtable_and_sstables() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path());
        opts.memtable_size_threshold = 1;
        let e = Engine::open(opts).unwrap();

        put(&e, b"a", b"1", 10, 20);
        put(&e, b"c", b"3", 10, 20);
        put(&e, b"b", b"2", 10, 20);
        put(&e, b"b", b"2b", 30, 40);
        assert!(e.sstable_count() > 0, "the tiny threshold should have flushed SSTables");

        let all = e.scan(b"", b"", 1000, 0, true).unwrap();
        assert_eq!(
            all,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2b".to_vec()), // newest version wins across levels
                (b"c".to_vec(), b"3".to_vec()),
            ],
        );
    }
}

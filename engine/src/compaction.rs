//! Merges neighbouring SSTables, so reads search a few files however much is written.
//!
//! Only neighbours are merged, and the result takes their place in the list, so newer files still
//! win over older ones. A merge never changes what a read returns, except for old versions that the
//! owner of a table gave up through [`Engine::set_version_cutoff`](crate::Engine::set_version_cutoff).

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::keys::{decode_data_key, version_of_same_key, Cf};
use crate::memtable::MemValue;
use crate::sstable::{SstReader, SstWriter};

/// Given a user key, the time up to which only its newest version is still needed. `None` keeps
/// every version.
pub type VersionCutoff = dyn Fn(&[u8]) -> Option<u64> + Send + Sync;

const MIN_RUN: usize = 4;

/// The files to merge next, given all sizes, oldest first. Starting at the newest, it takes each
/// older file that is at most 1.5 times what it already has. That keeps about ten files for 10 GB
/// and writes each byte about six times.
pub fn pick(sizes: &[u64]) -> Option<Range<usize>> {
    let (mut start, mut taken) = (sizes.len(), 0);
    while start > 0 && (taken == 0 || sizes[start - 1] <= taken + taken / 2) {
        start -= 1;
        taken += sizes[start];
    }
    (sizes.len() - start >= MIN_RUN).then_some(start..sizes.len())
}

/// Merge `inputs`, oldest first, into a new file at `path`. `has_oldest` says that no older file
/// exists, so a tombstone has nothing left to hide. Returns `false` if `stop` cut it short.
pub fn merge(
    inputs: &[Arc<SstReader>],
    path: &Path,
    has_oldest: bool,
    cutoff: Option<&VersionCutoff>,
    stop: &AtomicBool,
) -> Result<bool> {
    let mut files: Vec<_> = inputs.iter().rev().map(|s| s.entries_from(0)).collect();
    // The smallest key first, and its newest entry first, because `files` is newest first.
    let mut heads = BinaryHeap::new();
    for (age, file) in files.iter_mut().enumerate() {
        if let Some(entry) = file.next() {
            let (key, value) = entry?;
            heads.push(Reverse((key, age, value)));
        }
    }

    let mut out = SstWriter::create(path)?;
    let mut last: Option<Vec<u8>> = None;
    // The version that makes every older one of its key unneeded. Values come before commit records,
    // so if the cutoff moves in between, a kept record still has its value.
    let mut settled: Option<Vec<u8>> = None;
    while let Some(Reverse((key, age, value))) = heads.pop() {
        if stop.load(Ordering::SeqCst) {
            return Ok(false);
        }
        if let Some(entry) = files[age].next() {
            let (key, value) = entry?;
            heads.push(Reverse((key, age, value)));
        }
        if last.as_ref() == Some(&key) {
            continue;
        }
        let (cf, cf_key) = split_cf(&key)?;
        let keep = if MemValue::decode(&value) == Some(MemValue::Delete) {
            !has_oldest
        } else if cf == Cf::Lock {
            true
        } else {
            let unneeded = settled.as_ref().is_some_and(|s| version_of_same_key(&key, s).is_some());
            if !unneeded && cutoff.is_some_and(|c| is_settled(c, cf_key)) {
                settled = Some(key.clone());
            }
            !unneeded
        };
        if keep {
            out.add(cf, cf_key, &value)?;
        }
        last = Some(key);
    }
    out.finish()?;
    Ok(true)
}

fn split_cf(key: &[u8]) -> Result<(Cf, &[u8])> {
    let (&cf, cf_key) = key.split_first().ok_or_else(|| Error::corruption("empty sstable key"))?;
    Ok((Cf::from_u8(cf).ok_or_else(|| Error::corruption("sstable column family"))?, cf_key))
}

fn is_settled(cutoff: &VersionCutoff, data_key: &[u8]) -> bool {
    decode_data_key(data_key).is_some_and(|(key, ts)| cutoff(&key).is_some_and(|at| ts <= at))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::keys::{encode_data_key, encode_write_value, Value};
    use crate::{Engine, FsyncMode, Mutation, Options, Transaction, WriteBatch};

    fn open(dir: &Path, compaction: bool) -> Engine {
        let opts = Options::new(dir)
            .with_memtable_threshold(1024)
            .with_fsync_mode(FsyncMode::None)
            .with_compaction(compaction);
        Engine::open(opts).unwrap()
    }

    fn version(eng: &Engine, key: &[u8], ts: u64, value: Value) {
        let mut b = WriteBatch::new();
        b.put(Cf::Default, encode_data_key(key, ts), value.encode());
        b.put(Cf::Write, encode_data_key(key, ts), encode_write_value(ts).to_vec());
        eng.write(b).unwrap();
    }

    fn ssts(dir: &Path) -> Vec<PathBuf> {
        let mut files: Vec<_> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).collect();
        files.retain(|p| p.extension().is_some_and(|x| x == "sst"));
        files.sort();
        files
    }

    fn entries(path: &Path) -> Vec<(Vec<u8>, Vec<u8>)> {
        SstReader::open(path, 0).unwrap().entries_from(0).map(Result::unwrap).collect()
    }

    fn random(seed: &mut u64, below: u64) -> u64 {
        *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (*seed >> 33) % below
    }

    /// Commits, rollbacks, deletes and unfinished transactions on a few keys.
    fn random_history(eng: &Engine, seed: &mut u64) {
        for ts in (10..2500u64).step_by(10) {
            let key = |n: u64| format!("k{n}").into_bytes();
            let (a, b) = (random(seed, 12), 12 + random(seed, 12));
            let value = |n| match n {
                0 => Mutation::delete(key(a)),
                _ => Mutation::put(key(a), ts.to_be_bytes()),
            };
            let muts = vec![value(random(seed, 4)), Mutation::put(key(b), b"other".to_vec())];
            let txn = Transaction::new(eng, ts, muts).unwrap();
            if txn.prewrite(ts + 50).is_err() {
                // An older transaction is unfinished: settle it, as a reader would.
                let _ = eng.mvcc_get(&key(a), ts + 100);
                let _ = eng.mvcc_get(&key(b), ts + 100);
                continue;
            }
            match random(seed, 5) {
                0 => eng.resolve_rollback(&key(a), ts).unwrap(),
                1 => {} // the client crashed
                2 => drop(txn.commit_primary(ts + 5).unwrap()),
                _ => drop(txn.commit(ts + 5).unwrap()),
            }
        }
    }

    #[test]
    fn few_files_stay_however_many_are_flushed() {
        assert_eq!(pick(&[]), None);
        assert_eq!(pick(&[1, 1, 1]), None);
        assert_eq!(pick(&[9, 1, 1, 1, 1]), Some(1..5), "the large file is not worth rewriting");
        assert_eq!(pick(&[6, 1, 1, 1, 1]), Some(0..5));
        let mut sizes = Vec::new();
        for _ in 0..2560 {
            sizes.push(4);
            while let Some(run) = pick(&sizes) {
                let merged = sizes[run.clone()].iter().sum();
                sizes.splice(run, [merged]);
            }
            assert!(sizes.len() <= 11, "{sizes:?}");
        }
    }

    #[test]
    fn merging_changes_no_read_and_removes_what_is_hidden() {
        for mut seed in 1..=3 {
            let dir = tempfile::tempdir().unwrap();
            let eng = open(dir.path(), false);
            random_history(&eng, &mut seed);
            let answers = || {
                let gets: Vec<_> = (0..24 * 5)
                    .map(|i| eng.mvcc_get_unresolved(format!("k{}", i % 24).as_bytes(), i * 21).ok())
                    .collect();
                (eng.dump_range(b"", b"").unwrap(), eng.scan_versions(b"", b"", 0).unwrap(), gets)
            };
            let before = answers();
            for _ in 0..5 {
                let start = random(&mut seed, eng.sstable_count() as u64 - 4) as usize;
                assert!(eng.compact(start..start + 2 + random(&mut seed, 3) as usize).unwrap());
                assert!(answers() == before, "after merging from {start}");
            }
            let hidden = |v: &[u8]| MemValue::decode(v) == Some(MemValue::Delete);
            assert!(ssts(dir.path()).iter().skip(1).any(|f| entries(f).iter().any(|(_, v)| hidden(v))));

            assert!(eng.compact(0..eng.sstable_count()).unwrap());
            assert!(answers() == before, "after merging everything");
            let files = ssts(dir.path());
            assert_eq!(files.len(), 1, "the merged files are gone");
            assert!(!entries(&files[0]).iter().any(|(_, v)| hidden(v)), "a tombstone hides nothing here");
        }
    }

    #[test]
    fn a_crash_at_any_step_of_a_merge_loses_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let eng = open(dir.path(), false);
        random_history(&eng, &mut 5);
        let before = eng.dump_range(b"", b"").unwrap();
        let copy = |from: &Path| {
            let to = tempfile::tempdir().unwrap();
            for f in std::fs::read_dir(from).unwrap().map(|e| e.unwrap()) {
                std::fs::copy(f.path(), to.path().join(f.file_name())).unwrap();
            }
            to
        };
        // The unmerged files, with a merged one that the manifest does not list yet.
        let unlisted = copy(dir.path());
        std::fs::write(unlisted.path().join(format!("{:020}.sst", 9_999)), b"half written").unwrap();

        // The new manifest, with the old files not deleted yet.
        assert!(eng.compact(1..eng.sstable_count() - 1).unwrap());
        let undeleted = copy(dir.path());
        for f in ssts(unlisted.path()) {
            let to = undeleted.path().join(f.file_name().unwrap());
            if !to.exists() {
                std::fs::copy(f, to).unwrap();
            }
        }
        drop(eng);
        for crashed in [&unlisted, &undeleted, &dir] {
            let eng = open(crashed.path(), false);
            assert!(eng.dump_range(b"", b"").unwrap() == before);
            assert_eq!(ssts(crashed.path()).len(), eng.sstable_count(), "leftover files are deleted");
        }
    }

    #[test]
    fn a_damaged_file_stops_merging_but_not_the_engine() {
        let dir = tempfile::tempdir().unwrap();
        {
            let eng = open(dir.path(), false);
            (1..200u64).for_each(|ts| version(&eng, &ts.to_be_bytes(), ts, Value::Put(vec![7; 20])));
        }
        let files = ssts(dir.path());
        let mut bytes = std::fs::read(&files[1]).unwrap();
        bytes[9] ^= 1;
        std::fs::write(&files[1], bytes).unwrap();

        let eng = open(dir.path(), true);
        for ts in 200..400u64 {
            version(&eng, &ts.to_be_bytes(), ts, Value::Put(vec![7; 20]));
        }
        let kept: Vec<_> = ssts(dir.path()).into_iter().take(files.len()).collect();
        assert_eq!(kept, files, "nothing was merged away");
        let files = ssts(dir.path());
        assert_eq!(files.len(), eng.sstable_count(), "no failed output is left behind");
        let last = dir.path().join(format!("{:020}.sst", files.len() + 1));
        assert_eq!(files.last(), Some(&last), "only one merge was tried");
    }

    #[test]
    fn a_cutoff_drops_only_versions_no_reader_needs() {
        let dir = tempfile::tempdir().unwrap();
        let eng = open(dir.path(), false);
        eng.set_version_cutoff(|key| key.starts_with(b"ap").then_some(500));
        for ts in 1..=600u64 {
            version(&eng, b"ap/live", ts, Value::Put(ts.to_be_bytes().to_vec()));
            version(&eng, b"cp/live", ts, Value::Put(ts.to_be_bytes().to_vec()));
        }
        (1..=100).for_each(|ts| version(&eng, b"ap/quiet", ts, Value::Put(b"v".to_vec())));
        version(&eng, b"ap/gone", 1, Value::Put(b"v".to_vec()));
        version(&eng, b"ap/gone", 2, Value::Delete);
        for i in 0..40u64 {
            version(&eng, b"cp/filler", 1000 + i, Value::Put(vec![0; 50])); // flush the rest
        }
        let newest = eng.scan_versions(b"", b"", 0).unwrap();
        assert!(eng.compact(0..eng.sstable_count()).unwrap());
        assert!(eng.scan_versions(b"", b"", 0).unwrap() == newest);

        for cf in [Cf::Default, Cf::Write] {
            let versions = |key: &[u8]| -> Vec<u64> {
                eng.iter_cf(cf, &encode_data_key(key, u64::MAX), b"")
                    .map_while(|e| decode_data_key(&e.unwrap().0).filter(|(k, _)| k == key))
                    .map(|(_, ts)| ts)
                    .collect()
            };
            assert_eq!(versions(b"ap/live"), (500..=600).rev().collect::<Vec<_>>());
            assert_eq!(versions(b"ap/quiet"), [100]);
            assert_eq!(versions(b"ap/gone"), [2], "a delete must stay, or a peer brings the key back");
            assert_eq!(versions(b"cp/live").len(), 600);
        }
    }
}

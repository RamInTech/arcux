//! What a CP region's Raft group does to the engine: apply log entries, and capture or restore a
//! snapshot.

use std::sync::Arc;

use arcux_engine::encoding::{get_length_prefixed, put_length_prefixed};
use arcux_engine::keys::{encode_data_key, encode_write_value};
use arcux_engine::{Cf, Engine, Error, Mutation, Transaction, Value, WriteBatch};
use arcux_pd::RegionRegistry;

use crate::catalog;
use crate::raft_cmd::Command;
use crate::raft_group::{ApplyFn, RestoreFn, SnapshotFn};
use crate::request_log::{log_committed_write, logs_requests};

/// Build the function that applies committed log entries to the engine. It must be deterministic:
/// every replica applies the same entries to the same state. A Percolator conflict is an `Err`,
/// returned to the proposer. An empty entry is a new leader's no-op.
pub(crate) fn make_apply(
    engine: Arc<Engine>,
    tables: Arc<catalog::Catalog>,
    node_id: u64,
    region_id: u64,
) -> ApplyFn {
    // The entry is already durable in the Raft log, and is applied again after a restart.
    let engine = Engine::without_sync(&engine);
    Arc::new(move |data: &[u8]| -> Result<(), Error> {
        if data.is_empty() {
            return Ok(());
        }
        match Command::decode(data) {
            Some(Command::Autocommit(batch)) => {
                log_committed_write(&tables.snapshot(), region_id, node_id, &batch);
                engine.write(batch)?;
                Ok(())
            }
            Some(Command::Prewrite { mutations, primary, start_ts, ttl }) => {
                prewrite_region(&engine, &mutations, &primary, start_ts, ttl)
            }
            Some(Command::Resolve { keys, start_ts, commit_ts }) => {
                resolve_keys(&engine, &keys, start_ts, commit_ts)
            }
            Some(Command::Commit { primary, keys, start_ts, commit_ts }) => {
                if logs_requests() {
                    eprintln!(
                        "[kv region {region_id}] node {node_id}: committed txn ({} key(s)) @ {commit_ts} (raft)",
                        keys.len()
                    );
                }
                // Commit reads only the keys, so the values are placeholders. The primary must come
                // first.
                let mut muts = vec![Mutation::delete(primary.clone())];
                for k in &keys {
                    if k != &primary {
                        muts.push(Mutation::delete(k.clone()));
                    }
                }
                Transaction::new(&engine, start_ts, muts)?.commit(commit_ts).map(|_| ())
            }
            None => Err(Error::corruption("undecodable raft command")),
        }
    })
}

/// Prewrite one region's part of a transaction. Each lock records the global `primary`, which may
/// be in another region; [`Transaction::prewrite`] would wrongly use `mutations[0]`.
///
/// On a conflict it rolls back the locks taken here and returns the error. The coordinator rolls
/// back the other regions.
pub(crate) fn prewrite_region(
    engine: &Engine,
    mutations: &[Mutation],
    primary: &[u8],
    start_ts: u64,
    ttl: u64,
) -> Result<(), Error> {
    let mut acquired: Vec<Vec<u8>> = Vec::new();
    let mut result = Ok(());
    for m in mutations {
        match engine.prewrite_one(&m.key, &m.value, primary, start_ts, ttl) {
            Ok(_) => acquired.push(m.key.clone()),
            Err(e) => {
                result = Err(e);
                break;
            }
        }
    }
    if result.is_err() {
        for k in &acquired {
            let _ = engine.resolve_rollback(k, start_ts);
        }
    }
    result
}

/// Roll `keys` forward to `commit_ts`, or back if it is 0. Only touches locks `start_ts` still holds.
pub(crate) fn resolve_keys(engine: &Engine, keys: &[Vec<u8>], start_ts: u64, commit_ts: u64) -> Result<(), Error> {
    for k in keys {
        if commit_ts == 0 {
            engine.resolve_rollback(k, start_ts)?;
        } else {
            engine.resolve_commit(k, start_ts, commit_ts)?;
        }
    }
    Ok(())
}

/// A finished single-key write: the value in the Default CF at `start_ts`, and the commit record in
/// the Write CF at `commit_ts`. It has no lock. Applying it twice is harmless, because the keys
/// include the timestamps.
pub(crate) fn committed_batch(key: &[u8], value: &Value, start_ts: u64, commit_ts: u64) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.put(Cf::Default, encode_data_key(key, start_ts), value.encode());
    b.put(Cf::Write, encode_data_key(key, commit_ts), encode_write_value(start_ts).to_vec());
    b
}

/// Leads every snapshot payload. Bump it when the layout changes, so a node running another build
/// refuses the snapshot instead of misreading it.
const SNAPSHOT_VERSION: u8 = 1;

/// `[version:u8][start][end][batch]`, with `start` and `end` length-prefixed.
fn encode_snapshot(start: &[u8], end: &[u8], dump: &WriteBatch) -> Vec<u8> {
    let mut b = vec![SNAPSHOT_VERSION];
    put_length_prefixed(&mut b, start);
    put_length_prefixed(&mut b, end);
    b.extend_from_slice(&dump.encode());
    b
}

/// Inverse of [`encode_snapshot`]. `None` if malformed or of another version.
fn decode_snapshot(bytes: &[u8]) -> Option<(Vec<u8>, Vec<u8>, WriteBatch)> {
    let rest = bytes.strip_prefix(&[SNAPSHOT_VERSION])?;
    let mut pos = 0;
    let start = get_length_prefixed(rest, &mut pos)?.to_vec();
    let end = get_length_prefixed(rest, &mut pos)?.to_vec();
    Some((start, end, WriteBatch::decode(&rest[pos..])?))
}

/// The region's `[start, end)` now, or the fallback if it is not in the routing table. Splits narrow
/// a region while its group runs, so its founding range may include keys other regions now own.
fn current_range(regions: &RegionRegistry, id: u64, fallback: &(Vec<u8>, Vec<u8>)) -> (Vec<u8>, Vec<u8>) {
    regions.by_id(id).map(|r| (r.start, r.end)).unwrap_or_else(|| fallback.clone())
}

/// Build the function that captures a region for a Raft snapshot: everything stored in its current
/// range, as it is stored. Later log entries and reads depend on more than the latest values: the
/// conflict check needs real commit timestamps, a pending commit needs its lock and staged value,
/// and lock resolution and older snapshots need the version history.
///
/// `founding_range` is used only if the region is no longer in the routing table.
pub(crate) fn make_snapshot(
    engine: Arc<Engine>,
    regions: Arc<RegionRegistry>,
    region_id: u64,
    founding_range: (Vec<u8>, Vec<u8>),
) -> SnapshotFn {
    Arc::new(move || -> Result<Vec<u8>, Error> {
        let (start, end) = current_range(&regions, region_id, &founding_range);
        let dump = engine.dump_range(&start, &end)?;
        // The log is about to be truncated, so the engine must be able to recover without it.
        engine.sync()?;
        Ok(encode_snapshot(&start, &end, &dump))
    })
}

/// Build the function that makes a region's stored state equal to a [`make_snapshot`] payload. It
/// is atomic and can be repeated. It touches only keys that both the snapshot and this node's copy
/// of the region cover, because the other keys belong to other regions.
///
/// Panics on failure: the Raft log already counts the snapshot as applied, so continuing would
/// serve wrong data.
pub(crate) fn make_restore(
    engine: Arc<Engine>,
    regions: Arc<RegionRegistry>,
    region_id: u64,
    founding_range: (Vec<u8>, Vec<u8>),
) -> RestoreFn {
    Arc::new(move |bytes: &[u8]| {
        let (snap_start, snap_end, mut dump) = decode_snapshot(bytes)
            .unwrap_or_else(|| panic!("region {region_id}: unreadable snapshot, or from another build"));
        let (start, end) = current_range(&regions, region_id, &founding_range);
        let start = start.max(snap_start);
        let end = match (end.is_empty(), snap_end.is_empty()) {
            (true, _) => snap_end,
            (_, true) => end,
            _ => end.min(snap_end),
        };
        dump.retain_range(&start, &end);
        engine
            .replace_range(&start, &end, dump)
            .unwrap_or_else(|e| panic!("region {region_id}: snapshot restore failed: {e}"));
    })
}

#[cfg(test)]
mod tests {
    use arcux_engine::keys::decode_data_key;
    use arcux_engine::{Options, TxnStatus};
    use arcux_pd::Region;

    use super::*;

    /// A split narrows a region while its group runs, so a snapshot must scan the current range.
    #[test]
    fn a_snapshot_covers_the_regions_current_range_not_its_founding_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(Options::new(dir.path().join("engine"))).expect("engine"));
        // One region over the whole keyspace.
        let regions = Arc::new(RegionRegistry::open(dir.path().join("regions")).expect("regions"));
        let region_id = regions.list()[0].id;

        for key in [catalog::table_key(0, b"a"), catalog::table_key(1, b"o1")] {
            engine.write(committed_batch(&key, &Value::Put(b"v".to_vec()), 1, 2)).expect("write");
        }

        let snapshot = make_snapshot(engine.clone(), regions.clone(), region_id, Default::default());
        let versions = || decode_snapshot(&snapshot().unwrap()).unwrap().2.ops;
        assert_eq!(versions().iter().filter(|op| op.cf() == Cf::Write).count(), 2, "before the carve");

        // Carve table 1 off the tail: the region now ends at `be32(1)`.
        regions.split(&catalog::table_range(1).0).expect("split");

        let keys: Vec<Vec<u8>> = versions()
            .iter()
            .filter(|op| op.cf() == Cf::Write)
            .map(|op| decode_data_key(op.key()).unwrap().0)
            .collect();
        assert_eq!(
            keys,
            vec![catalog::table_key(0, b"a")],
            "the snapshot must not carry table 1's keys once the region no longer owns them"
        );
    }

    /// One node's engine and routing table: region 1 is table 0, region 2 is table 1.
    struct Replica {
        _dir: tempfile::TempDir,
        engine: Arc<Engine>,
        regions: Arc<RegionRegistry>,
        apply: ApplyFn,
    }

    impl Replica {
        fn new() -> Replica {
            let dir = tempfile::tempdir().expect("tempdir");
            let engine = Arc::new(Engine::open(Options::new(dir.path().join("engine"))).expect("engine"));
            let regions = Arc::new(RegionRegistry::open(dir.path().join("regions")).expect("regions"));
            regions.split(&catalog::table_range(1).0).expect("split");
            let tables = catalog::Catalog::bootstrap();
            let apply = make_apply(engine.clone(), tables, 1, 1);
            Replica { _dir: dir, engine, regions, apply }
        }

        fn apply(&self, cmd: Command) -> Result<(), Error> {
            (self.apply)(&cmd.encode())
        }

        fn put(&self, table: catalog::TableId, key: &[u8], value: &[u8], start_ts: u64) {
            let key = catalog::table_key(table, key);
            let batch = committed_batch(&key, &Value::Put(value.to_vec()), start_ts, start_ts + 1);
            self.apply(Command::Autocommit(batch)).expect("put");
        }

        fn prewrite(&self, key: &[u8], value: Value, start_ts: u64) -> Result<(), Error> {
            let key = catalog::table_key(0, key);
            let mutations = vec![Mutation { key: key.clone(), value }];
            self.apply(Command::Prewrite { mutations, primary: key, start_ts, ttl: u64::MAX })
        }

        fn commit(&self, key: &[u8], start_ts: u64) {
            let key = catalog::table_key(0, key);
            let commit_ts = start_ts + 1;
            self.apply(Command::Commit { primary: key.clone(), keys: vec![key], start_ts, commit_ts })
                .expect("commit");
        }

        fn get(&self, key: &[u8], read_ts: u64) -> Result<Option<Vec<u8>>, Error> {
            self.engine.mvcc_get_unresolved(&catalog::table_key(0, key), read_ts)
        }

        fn snapshot(&self) -> Vec<u8> {
            make_snapshot(self.engine.clone(), self.regions.clone(), 1, Default::default())().expect("snapshot")
        }

        fn restore(&self, snapshot: &[u8]) {
            make_restore(self.engine.clone(), self.regions.clone(), 1, Default::default())(snapshot);
        }
    }

    /// A leader, and a follower that fell behind and then installed the leader's snapshot. A put at
    /// `start_ts` commits at `start_ts + 1`.
    fn leader_and_restored_follower() -> (Replica, Replica) {
        let (leader, follower) = (Replica::new(), Replica::new());
        for r in [&leader, &follower] {
            r.put(0, b"updated", b"old", 1);
            r.put(0, b"deleted", b"old", 3);
            r.put(0, b"locked", b"old", 5);
        }
        // Another region's data, which differs so that a leak shows.
        leader.put(1, b"other", b"leader", 1);
        follower.put(1, b"other", b"follower", 1);
        // Left on the follower by an earlier life of the replica.
        follower.put(0, b"stray", b"stray", 7);
        follower.prewrite(b"stray lock", Value::Put(b"stray".to_vec()), 7).expect("prewrite");

        // What the follower missed.
        leader.put(0, b"updated", b"mid", 11);
        leader.put(0, b"updated", b"new", 13);
        leader.prewrite(b"deleted", Value::Delete, 15).expect("prewrite");
        leader.commit(b"deleted", 15);
        leader.prewrite(b"locked", Value::Put(b"staged".to_vec()), 17).expect("prewrite");

        let snapshot = leader.snapshot();
        follower.restore(&snapshot);
        follower.restore(&snapshot); // after a crash it runs again
        (leader, follower)
    }

    #[test]
    fn a_restored_replica_reads_like_its_leader() {
        let (leader, follower) = leader_and_restored_follower();
        assert_eq!(follower.get(b"updated", 100).unwrap(), Some(b"new".to_vec()));
        assert_eq!(follower.get(b"updated", 12).unwrap(), Some(b"mid".to_vec()), "an older snapshot");
        assert_eq!(follower.get(b"deleted", 100).unwrap(), None);
        assert_eq!(follower.get(b"stray", 100).unwrap(), None, "a key the leader does not have");
        let (start, end) = catalog::table_range(0);
        assert_eq!(
            follower.engine.dump_range(&start, &end).unwrap(),
            leader.engine.dump_range(&start, &end).unwrap(),
        );
    }

    /// Replicas stay equal only if later entries succeed or conflict alike on each.
    #[test]
    fn a_restored_replica_applies_later_entries_like_its_leader() {
        let (leader, follower) = leader_and_restored_follower();
        for r in [&leader, &follower] {
            let put = || Value::Put(b"later".to_vec());
            assert!(r.prewrite(b"updated", put(), 12).is_err(), "a newer commit exists");
            assert!(r.prewrite(b"deleted", put(), 12).is_err(), "a newer delete exists");
            assert!(r.prewrite(b"locked", put(), 21).is_err(), "locked");
            assert!(r.prewrite(b"stray", put(), 5).is_ok(), "a removed version cannot conflict");
            assert!(r.prewrite(b"stray lock", put(), 23).is_ok(), "a removed lock cannot conflict");
        }
    }

    #[test]
    fn a_restored_replica_keeps_locks_and_transaction_fates() {
        let (leader, follower) = leader_and_restored_follower();
        for r in [&leader, &follower] {
            assert!(matches!(r.get(b"locked", 100), Err(Error::KeyIsLocked(_))));
            assert_eq!(r.get(b"locked", 16).unwrap(), Some(b"old".to_vec()), "before the lock");
            r.commit(b"locked", 17);
            assert_eq!(r.get(b"locked", 100).unwrap(), Some(b"staged".to_vec()));

            // The commit record that says 11 committed is no longer the newest.
            let fate = r.engine.check_txn_status_peek(&catalog::table_key(0, b"updated"), 11).unwrap();
            assert_eq!(fate, TxnStatus::Committed(12));
        }
    }

    /// The routing tables of two replicas can differ for a moment around a split.
    #[test]
    fn a_restore_leaves_other_regions_alone() {
        let other = catalog::table_key(1, b"other");
        let read = |r: &Replica| r.engine.mvcc_get_unresolved(&other, 100).unwrap();
        let unsplit = Region { id: 1, start: vec![], end: vec![], epoch: 1 };
        let (_leader, follower) = leader_and_restored_follower();
        assert_eq!(read(&follower), Some(b"follower".to_vec()));

        // A leader that has not seen the split sends table 1's keys too.
        let behind = Replica::new();
        behind.regions.replace(vec![unsplit.clone()]);
        behind.put(1, b"other", b"leader", 1);
        follower.restore(&behind.snapshot());
        assert_eq!(read(&follower), Some(b"follower".to_vec()));

        // A follower that has not seen it keeps the keys the snapshot does not cover.
        follower.regions.replace(vec![unsplit.clone()]);
        follower.restore(&Replica::new().snapshot());
        assert_eq!(read(&follower), Some(b"follower".to_vec()));
    }

    #[test]
    #[should_panic(expected = "unreadable snapshot")]
    fn a_truncated_snapshot_is_refused() {
        let (leader, follower) = leader_and_restored_follower();
        let snapshot = leader.snapshot();
        follower.restore(&snapshot[..snapshot.len() - 1]);
    }
}

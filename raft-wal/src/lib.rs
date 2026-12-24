//! `WalStorage`: a durable [`arcux_raft::Storage`] for the data nodes' region groups and for PD.
//!
//! It is a separate crate because `server` depends on `pd`, so neither can own it, while `raft`
//! stays free of dependencies and `engine` knows nothing of Raft.
//!
//! Every write except `append_unsynced` is `fsync`ed before returning, because Raft must not reply
//! before its state is durable. A failed write panics: the trait cannot return an error, and the
//! node must not continue as if the write had succeeded.
//!
//! - Log: records in the engine's WAL format (CRC32C-checked, torn tail recoverable). The record
//!   `seq` is the entry's index.
//! - Hard state and snapshot: small files replaced atomically (temp file, `fsync`, rename).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use arcux_engine::fsutil::{atomic_write, read_optional, sync_dir};
use arcux_engine::wal::{WalReader, WalWriter};
use arcux_engine::FsyncMode;
use arcux_raft::{Entry, EntryType, HardState, Snapshot, Storage};

const LOG_FILE: &str = "raft.log";
const HARDSTATE_FILE: &str = "raft.hardstate";
const SNAPSHOT_FILE: &str = "raft.snapshot";
/// Raft needs a real flush before it acts on a write.
const SYNC: FsyncMode = FsyncMode::Fsync;

/// A durable Raft `Storage`. `log`, `hard` and `snap` mirror the files for fast reads. After
/// compaction the log file holds only entries above `snap.last_included_index`, still under their
/// absolute indices.
pub struct WalStorage {
    dir: PathBuf,
    hard: HardState,
    log: Vec<Entry>,
    snap: Option<Snapshot>,
    writer: WalWriter,
}

impl WalStorage {
    /// Open the store under `dir`, creating it if absent, and recover term, vote, snapshot and log.
    /// A torn tail from a crash mid-append is discarded; it was never acknowledged. Any other damage
    /// is an error: a node that forgot its vote or its log could help elect two leaders.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<WalStorage> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let log_path = dir.join(LOG_FILE);

        // The snapshot fixes where the log starts. A crash between writing the snapshot and
        // rewriting the log leaves old records at or below `base`, which replay skips.
        let snap = match read_optional(&dir.join(SNAPSHOT_FILE))? {
            Some(b) => Some(decode_snapshot(&b).ok_or_else(|| damaged(SNAPSHOT_FILE))?),
            None => None,
        };
        let base = snap.as_ref().map(|s| s.last_included_index).unwrap_or(0);

        // Replay up to the first damaged record (the torn tail).
        let mut log = Vec::new();
        let mut valid_len = 0u64;
        if log_path.exists() {
            let mut reader = WalReader::open(&log_path).map_err(to_io)?;
            while let Some((seq, payload)) = reader.next_record() {
                match decode_entry(seq, &payload) {
                    Some(e) if e.index > base => {
                        if e.index != base + log.len() as u64 + 1 {
                            return Err(damaged(LOG_FILE)); // entries are missing
                        }
                        log.push(e);
                    }
                    Some(_) => {} // superseded by the snapshot
                    None => break, // malformed payload: treat as the tail
                }
            }
            valid_len = reader.valid_len() as u64;
        }
        // Cut off the torn tail so new appends start on a clean boundary.
        if log_path.exists() {
            let f = File::options().write(true).open(&log_path)?;
            f.set_len(valid_len)?;
            f.sync_all()?;
        } else {
            File::create(&log_path)?;
            sync_dir(&dir);
        }

        let hard = match read_optional(&dir.join(HARDSTATE_FILE))? {
            Some(b) => decode_hard_state(&b).ok_or_else(|| damaged(HARDSTATE_FILE))?,
            None => HardState::default(),
        };
        let writer = WalWriter::open_append(&log_path).map_err(to_io)?;
        Ok(WalStorage { dir, hard, log, snap, writer })
    }

    /// The snapshot's `last_included_index`, or 0 if never compacted.
    fn base(&self) -> u64 {
        self.snap.as_ref().map(|s| s.last_included_index).unwrap_or(0)
    }

    fn snapshot_path(&self) -> PathBuf {
        self.dir.join(SNAPSHOT_FILE)
    }

    fn hardstate_path(&self) -> PathBuf {
        self.dir.join(HARDSTATE_FILE)
    }

    /// Rewrite the log file from the in-memory `log`, through a temp file and rename, then reopen
    /// it for appending.
    fn rewrite_log(&mut self) {
        let log_path = self.dir.join(LOG_FILE);
        let tmp = self.dir.join("raft.log.tmp");
        let mut w = WalWriter::create(&tmp).expect("create temp raft log");
        for e in &self.log {
            w.append(e.index, &encode_entry(e)).expect("rewrite raft log");
        }
        w.sync(SYNC).expect("sync rewritten raft log");
        std::fs::rename(&tmp, &log_path).expect("rename rewritten raft log");
        // Or a power cut could bring back the old file, without the entries appended to the new one.
        sync_dir(&self.dir);
        self.writer = WalWriter::open_append(&log_path).expect("reopen raft log");
    }
}

impl Storage for WalStorage {
    fn hard_state(&self) -> HardState {
        self.hard
    }

    fn save_hard_state(&mut self, hs: HardState) {
        self.hard = hs;
        atomic_write(&self.hardstate_path(), &encode_hard_state(&hs))
            .expect("persist raft hard state");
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
            self.writer.append(e.index, &encode_entry(e)).expect("append raft log entry");
            self.log.push(e.clone());
        }
    }

    fn sync(&mut self) {
        self.writer.sync(SYNC).expect("sync raft log");
    }

    fn truncate_suffix(&mut self, from: u64) {
        let base = self.base();
        let keep = if from <= base + 1 { 0 } else { ((from - base - 1) as usize).min(self.log.len()) };
        if keep >= self.log.len() {
            return;
        }
        self.log.truncate(keep);
        self.rewrite_log();
    }

    fn snapshot(&self) -> Option<Snapshot> {
        self.snap.clone()
    }

    fn first_index(&self) -> u64 {
        self.base() + 1
    }

    fn compact(&mut self, index: u64, term: u64, conf_state: Vec<u64>, learners: Vec<u64>, data: Vec<u8>) {
        if index <= self.base() {
            return; // already compacted this far
        }
        let base = self.base();
        let drop = ((index - base) as usize).min(self.log.len());
        self.log.drain(0..drop);
        // Persist the snapshot before shortening the log. After a crash in between, `open` skips
        // the old records. The other order would lose entries.
        self.snap = Some(Snapshot {
            last_included_index: index,
            last_included_term: term,
            conf_state,
            learners,
            data,
        });
        atomic_write(&self.snapshot_path(), &encode_snapshot(self.snap.as_ref().unwrap()))
            .expect("persist raft snapshot");
        self.rewrite_log();
    }

    fn apply_snapshot(&mut self, snap: Snapshot) {
        self.log.clear();
        self.snap = Some(snap);
        atomic_write(&self.snapshot_path(), &encode_snapshot(self.snap.as_ref().unwrap()))
            .expect("persist raft snapshot");
        self.rewrite_log();
    }
}

// ---- encoding helpers ----------------------------------------------------------------

/// WAL record payload: `[term:u64 BE][entry_type:u8][data...]`. `entry_type` is 0 for normal, 1 for
/// a config change. The index is the record's `seq`.
fn encode_entry(e: &Entry) -> Vec<u8> {
    let mut p = Vec::with_capacity(9 + e.data.len());
    p.extend_from_slice(&e.term.to_be_bytes());
    p.push(match e.entry_type {
        EntryType::Normal => 0,
        EntryType::ConfChange => 1,
    });
    p.extend_from_slice(&e.data);
    p
}

fn decode_entry(index: u64, payload: &[u8]) -> Option<Entry> {
    if payload.len() < 9 {
        return None;
    }
    let term = u64::from_be_bytes(payload[..8].try_into().unwrap());
    let entry_type = if payload[8] == 1 { EntryType::ConfChange } else { EntryType::Normal };
    Some(Entry { term, index, entry_type, data: payload[9..].to_vec() })
}

/// Hard state file: `[current_term:u64 BE][has_vote:u8][voted_for:u64 BE]`.
fn encode_hard_state(hs: &HardState) -> [u8; 17] {
    let mut b = [0u8; 17];
    b[..8].copy_from_slice(&hs.current_term.to_be_bytes());
    if let Some(v) = hs.voted_for {
        b[8] = 1;
        b[9..17].copy_from_slice(&v.to_be_bytes());
    }
    b
}

fn decode_hard_state(b: &[u8]) -> Option<HardState> {
    if b.len() < 17 {
        return None;
    }
    let current_term = u64::from_be_bytes(b[..8].try_into().unwrap());
    let voted_for =
        if b[8] == 1 { Some(u64::from_be_bytes(b[9..17].try_into().unwrap())) } else { None };
    Some(HardState { current_term, voted_for })
}

/// Snapshot file: `[last_included_index:u64 BE][last_included_term:u64 BE][nv:u32 BE]
/// [voter:u64 BE * nv][nl:u32 BE][learner:u64 BE * nl][data...]`.
fn encode_snapshot(s: &Snapshot) -> Vec<u8> {
    let mut b =
        Vec::with_capacity(24 + (s.conf_state.len() + s.learners.len()) * 8 + s.data.len());
    b.extend_from_slice(&s.last_included_index.to_be_bytes());
    b.extend_from_slice(&s.last_included_term.to_be_bytes());
    b.extend_from_slice(&(s.conf_state.len() as u32).to_be_bytes());
    for v in &s.conf_state {
        b.extend_from_slice(&v.to_be_bytes());
    }
    b.extend_from_slice(&(s.learners.len() as u32).to_be_bytes());
    for l in &s.learners {
        b.extend_from_slice(&l.to_be_bytes());
    }
    b.extend_from_slice(&s.data);
    b
}

fn decode_snapshot(b: &[u8]) -> Option<Snapshot> {
    if b.len() < 24 {
        return None;
    }
    let last_included_index = u64::from_be_bytes(b[..8].try_into().unwrap());
    let last_included_term = u64::from_be_bytes(b[8..16].try_into().unwrap());
    let mut p = 16;
    let read_ids = |b: &[u8], p: &mut usize| -> Option<Vec<u64>> {
        if *p + 4 > b.len() {
            return None;
        }
        let n = u32::from_be_bytes(b[*p..*p + 4].try_into().unwrap()) as usize;
        *p += 4;
        let mut ids = Vec::with_capacity(n);
        for _ in 0..n {
            if *p + 8 > b.len() {
                return None;
            }
            ids.push(u64::from_be_bytes(b[*p..*p + 8].try_into().unwrap()));
            *p += 8;
        }
        Some(ids)
    };
    let conf_state = read_ids(b, &mut p)?;
    let learners = read_ids(b, &mut p)?;
    Some(Snapshot {
        last_included_index,
        last_included_term,
        conf_state,
        learners,
        data: b[p..].to_vec(),
    })
}

fn damaged(file: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{file} is damaged; restore this node from a replica"))
}

fn to_io(e: arcux_engine::Error) -> io::Error {
    io::Error::other(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: u64, index: u64, data: &[u8]) -> Entry {
        Entry::normal(term, index, data.to_vec())
    }

    #[test]
    fn append_read_back_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = WalStorage::open(dir.path()).unwrap();
            s.save_hard_state(HardState { current_term: 7, voted_for: Some(3) });
            s.append(&[entry(7, 1, b"a"), entry(7, 2, b"bb")]);
            s.append(&[entry(8, 3, b"ccc")]);
            assert_eq!(s.last_index(), 3);
            assert_eq!(s.term(2), Some(7));
            assert_eq!(s.term(3), Some(8));
            assert_eq!(s.term(0), Some(0), "the empty-log sentinel");
            assert_eq!(s.entries(1, 3).len(), 3);
        }
        // Reopen to simulate a restart.
        let s = WalStorage::open(dir.path()).unwrap();
        assert_eq!(s.hard_state(), HardState { current_term: 7, voted_for: Some(3) });
        assert_eq!(s.last_index(), 3);
        assert_eq!(s.entries(1, 3), vec![entry(7, 1, b"a"), entry(7, 2, b"bb"), entry(8, 3, b"ccc")]);
    }

    #[test]
    fn truncate_suffix_drops_tail_durably() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = WalStorage::open(dir.path()).unwrap();
            s.append(&[entry(1, 1, b"a"), entry(1, 2, b"b"), entry(2, 3, b"c"), entry(2, 4, b"d")]);
            s.truncate_suffix(3);
            assert_eq!(s.last_index(), 2);
            // Append again, as a follower does when it resolves a conflict.
            s.append(&[entry(5, 3, b"C")]);
            assert_eq!(s.term(3), Some(5));
        }
        let s = WalStorage::open(dir.path()).unwrap();
        assert_eq!(s.last_index(), 3);
        assert_eq!(s.entries(1, 3), vec![entry(1, 1, b"a"), entry(1, 2, b"b"), entry(5, 3, b"C")]);
    }

    #[test]
    fn torn_tail_is_discarded_on_replay() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = WalStorage::open(dir.path()).unwrap();
            s.append(&[entry(1, 1, b"a"), entry(1, 2, b"b"), entry(1, 3, b"c")]);
        }
        // Simulate a crash mid-append with garbage after the last good record.
        {
            use std::io::Write;
            let mut f = File::options().append(true).open(dir.path().join(LOG_FILE)).unwrap();
            f.write_all(&[0xFF, 0xAB, 0x00, 0x01, 0x02]).unwrap();
        }
        let s = WalStorage::open(dir.path()).unwrap();
        assert_eq!(s.last_index(), 3);
        assert_eq!(s.entries(1, 3).len(), 3);
    }

    /// A node that forgot its vote could vote twice in one term.
    #[test]
    fn damaged_state_is_refused_not_treated_as_empty() {
        for file in [HARDSTATE_FILE, SNAPSHOT_FILE] {
            let dir = tempfile::tempdir().unwrap();
            WalStorage::open(dir.path()).unwrap();
            std::fs::write(dir.path().join(file), b"x").unwrap();
            assert!(WalStorage::open(dir.path()).is_err(), "{file}");
        }
    }

    #[test]
    fn compact_persists_snapshot_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = WalStorage::open(dir.path()).unwrap();
            s.append(&[entry(1, 1, b"a"), entry(1, 2, b"b"), entry(2, 3, b"c"), entry(2, 4, b"d")]);
            s.compact(3, 2, vec![1, 2, 3], vec![4], b"state@3".to_vec());

            assert_eq!(s.first_index(), 4);
            assert_eq!(s.last_index(), 4);
            assert_eq!(s.term(3), Some(2), "snapshot boundary term");
            assert_eq!(s.term(2), None, "compacted away");
            assert_eq!(s.entries(1, 4), vec![entry(2, 4, b"d")], "only the tail remains");
            assert_eq!(s.snapshot().unwrap().data, b"state@3");
        }
        // Restart: the snapshot and the remaining tail both recover.
        let mut s = WalStorage::open(dir.path()).unwrap();
        assert_eq!(s.first_index(), 4);
        assert_eq!(s.last_index(), 4);
        assert_eq!(s.term(3), Some(2));
        assert_eq!(s.entries(4, 4), vec![entry(2, 4, b"d")]);
        assert_eq!(
            s.snapshot().unwrap(),
            Snapshot {
                last_included_index: 3,
                last_included_term: 2,
                conf_state: vec![1, 2, 3],
                learners: vec![4],
                data: b"state@3".to_vec(),
            },
            "snapshot incl. membership survives restart",
        );

        s.append(&[entry(2, 5, b"e")]);
        assert_eq!(s.entries(4, 5), vec![entry(2, 4, b"d"), entry(2, 5, b"e")]);
    }

    #[test]
    fn apply_snapshot_supersedes_log_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut s = WalStorage::open(dir.path()).unwrap();
            s.append(&[entry(1, 1, b"a"), entry(1, 2, b"b")]);
            // Install a snapshot far ahead of the log.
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
            assert!(s.entries(1, 10).is_empty(), "old log superseded");
            s.append(&[entry(4, 11, b"k")]);
            assert_eq!(s.term(11), Some(4));
        }
        let s = WalStorage::open(dir.path()).unwrap();
        assert_eq!(s.first_index(), 11);
        assert_eq!(s.last_index(), 11);
        assert_eq!(s.term(10), Some(4), "installed snapshot boundary recovers");
        assert_eq!(s.entries(11, 11), vec![entry(4, 11, b"k")]);
    }
}

//! The engine core: WAL, memtables, SSTables and manifest as one durable store.
//!
//! One committer thread takes all writes. It appends a group to the WAL, applies it, fsyncs once,
//! then acks every writer. A full memtable is frozen and flushed to an SSTable, and a second thread
//! merges those (see [`crate::compaction`]). Reads go newest to oldest, and a tombstone hides
//! everything below it.

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, unbounded, Receiver, RecvTimeoutError, Sender};
use parking_lot::{Mutex, RwLock};

use crate::batch::WriteBatch;
use crate::compaction::{merge, pick, VersionCutoff};
use crate::error::{Error, Result};
use crate::fsutil::sync_dir;
use crate::keys::{decode_write_value, encode_data_key, version_of_same_key, Cf, Lock, LockKind};
use crate::manifest::Manifest;
use crate::memtable::{MemValue, Memtable};
use crate::options::Options;
use crate::sstable::filter::key_hash;
use crate::sstable::{SstReader, SstWriter};
use crate::wal::{WalReader, WalWriter};

const MAX_GROUP: usize = 1024;

/// Longest a write that skipped its fsync stays at risk.
const MAX_UNSYNCED: Duration = Duration::from_secs(1);

/// Marks a rolled-back primary, so a delayed prewrite cannot revive the transaction and commit it
/// in part. Reads never see it, because no commit record points to it.
const ROLLED_BACK: &[u8] = b"";

struct PrewriteSpec {
    key: Vec<u8>,
    value: Vec<u8>,
    primary: Vec<u8>,
    start_ts: u64,
    ttl: u64,
    kind: LockKind,
}

enum ResolveAction {
    Commit(u64), // commit_ts
    Rollback,
}

/// Applied only if the lock still belongs to `start_ts`; it may now be another transaction's.
struct ResolveSpec {
    key: Vec<u8>,
    start_ts: u64,
    action: ResolveAction,
}

/// `Prewrite` and `Resolve` need no per-key locks, because only the committer runs them.
enum Op {
    Write(WriteBatch),
    Prewrite(PrewriteSpec),
    Resolve(ResolveSpec),
    Sync,
}

struct Request {
    op: Op,
    sync: bool,
    ack: Sender<Result<u64>>,
}

struct Core {
    opts: Options,
    active: RwLock<Arc<Memtable>>,
    /// Oldest first.
    immutable: Mutex<Vec<Arc<Memtable>>>,
    /// Oldest first. Readers clone the `Arc` and read the files without the lock.
    sstables: RwLock<Arc<Vec<Arc<SstReader>>>>,
    wal: Mutex<WalWriter>,
    seq: AtomicU64,
    /// Changed only while `sstables` is locked, so the two always agree.
    last_flushed_seq: AtomicU64,
    /// Set when an append or fsync fails. What reached the disk is then unknown, so every later
    /// request must fail.
    wal_failed: AtomicBool,
    /// When the oldest write that is not yet durable was appended.
    unsynced_since: Mutex<Option<Instant>>,
    next_seg: AtomicU64,
    next_sst: AtomicU64,
    manifest_lock: Mutex<()>,
    /// Makes a batch visible in all CFs at once; otherwise a reader could see a lock gone but not
    /// the commit. Writers hold it to apply a batch or swap levels. Readers hold it while they
    /// search the memtables and take the SSTable list.
    read_gate: RwLock<()>,
    version_cutoff: OnceLock<Box<VersionCutoff>>,
    /// Tells the compactor that there is a new SSTable, or that `stopping` was set.
    wake_compactor: Sender<()>,
    stopping: AtomicBool,
}

impl Core {
    fn segment_path(&self, n: u64) -> PathBuf {
        self.opts.data_dir.join(format!("{n:020}.wal"))
    }
    fn sst_path(&self, n: u64) -> PathBuf {
        self.opts.data_dir.join(format!("{n:020}.sst"))
    }

    /// Ops are applied before the fsync so later ops in the group see earlier ones. Nothing is
    /// acked until the fsync.
    fn process_group(&self, group: &[Request]) -> Vec<Result<u64>> {
        if self.wal_failed.load(Ordering::SeqCst) {
            return group.iter().map(|_| Err(Error::corruption("an earlier WAL write failed"))).collect();
        }
        let mut results: Vec<Result<u64>> = Vec::with_capacity(group.len());
        let frozen: bool;
        {
            let mut wal = self.wal.lock();
            let active = self.active.read().clone();
            let mut unsynced_since = self.unsynced_since.lock();
            let mut sync = false;

            for req in group {
                sync |= req.sync;
                let batch = match &req.op {
                    Op::Write(b) => b.clone(),
                    Op::Sync => {
                        results.push(Ok(0));
                        continue;
                    }
                    Op::Prewrite(spec) => match self.check_prewrite(spec) {
                        Ok(()) => build_prewrite_batch(spec),
                        Err(e) => {
                            results.push(Err(e));
                            continue;
                        }
                    },
                    Op::Resolve(spec) => match self.current_lock(&spec.key) {
                        Ok(Some(lock)) if lock.start_ts == spec.start_ts => {
                            build_resolve_batch(spec, lock.primary == spec.key)
                        }
                        Ok(_) => {
                            results.push(Ok(0)); // the lock is gone or no longer ours
                            continue;
                        }
                        Err(e) => {
                            results.push(Err(e));
                            continue;
                        }
                    },
                };
                let seq = self.seq.load(Ordering::SeqCst) + 1;
                match wal.append(seq, &batch.encode()) {
                    Ok(()) => {
                        let _gate = self.read_gate.write();
                        active.apply(seq, &batch);
                        // Last, so readers always see everything up to `last_seq`.
                        self.seq.store(seq, Ordering::SeqCst);
                        unsynced_since.get_or_insert_with(Instant::now);
                        results.push(Ok(seq));
                    }
                    Err(e) => {
                        self.wal_failed.store(true, Ordering::SeqCst);
                        let msg = e.to_string();
                        results.push(Err(e));
                        return fail_group(results, group.len(), &format!("WAL append failed: {msg}"));
                    }
                }
            }

            // Always sync a full segment: a later `sync` covers only the current one.
            let full = active.approx_size() >= self.opts.memtable_size_threshold;
            let overdue = unsynced_since.is_some_and(|t| t.elapsed() >= MAX_UNSYNCED);
            if unsynced_since.is_some() && (sync || full || overdue) {
                if let Err(e) = wal.sync(self.opts.fsync_mode) {
                    self.wal_failed.store(true, Ordering::SeqCst);
                    return fail_group(results, group.len(), &format!("group fsync failed: {e}"));
                }
                *unsynced_since = None;
            }

            frozen = full;
            if full {
                self.rotate(&mut wal, active);
            }
        }
        if frozen && self.flush_frozen().is_ok() {
            self.remove_flushed_segments();
            let _ = self.wake_compactor.try_send(()); // full means it is about to look anyway
        }
        results
    }

    fn current_lock(&self, key: &[u8]) -> Result<Option<Lock>> {
        match self.get_cf(Cf::Lock, key)? {
            Some(b) => Ok(Some(Lock::decode(&b).ok_or_else(|| Error::corruption("lock decode"))?)),
            None => Ok(None),
        }
    }

    fn newest_commit_ts(&self, key: &[u8]) -> Result<Option<u64>> {
        Ok(self.newest_commit(key, u64::MAX)?.map(|(commit_ts, _)| commit_ts))
    }

    /// `(commit_ts, start_ts)` of `key`'s newest commit at or before `max_ts`.
    fn newest_commit(&self, key: &[u8], max_ts: u64) -> Result<Option<(u64, u64)>> {
        let mut from = encode_data_key(key, max_ts);
        let hash = key_hash(Cf::Write, &from);
        while let Some((wkey, value)) = self.seek_entry(Cf::Write, &from, Some(hash))? {
            let Some(commit_ts) = version_of_same_key(&wkey, &from) else { break };
            if let MemValue::Put(value) = value {
                let start_ts =
                    decode_write_value(&value).ok_or_else(|| Error::corruption("write-cf value"))?;
                return Ok(Some((commit_ts, start_ts)));
            }
            let Some(older) = commit_ts.checked_sub(1) else { break };
            from = encode_data_key(key, older);
        }
        Ok(None)
    }

    fn check_prewrite(&self, spec: &PrewriteSpec) -> Result<()> {
        let (key, start_ts) = (spec.key.as_slice(), spec.start_ts);
        if self.newest_commit_ts(key)?.is_some_and(|ts| ts >= start_ts) {
            return Err(Error::conflict("write conflict: a newer commit exists"));
        }
        match self.current_lock(key)? {
            // A repeat whose first reply was lost.
            Some(lock) if lock.start_ts == start_ts => return Ok(()),
            Some(_) => return Err(Error::KeyIsLocked("locked by another transaction".into())),
            None => {}
        }
        if key == spec.primary {
            let value = self.get_cf(Cf::Default, &encode_data_key(key, start_ts))?;
            if value.as_deref() == Some(ROLLED_BACK) {
                return Err(Error::conflict("the transaction was already rolled back"));
            }
        }
        Ok(())
    }

    /// The first live entry in `[from, end)`; an empty `end` is unbounded.
    fn seek_cf(&self, cf: Cf, from: &[u8], end: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let mut next = self.seek_entry(cf, from, None)?;
        while let Some((mut key, value)) = next.filter(|(key, _)| end.is_empty() || key.as_slice() < end) {
            if let MemValue::Put(value) = value {
                return Ok(Some((key, value)));
            }
            key.push(0); // the smallest key after this one
            next = self.seek_entry(cf, &key, None)?;
        }
        Ok(None)
    }

    /// The smallest key `>= from`, tombstones included. With `hash`, SSTables without that key are
    /// skipped, so only an entry of that key can be trusted.
    fn seek_entry(
        &self,
        cf: Cf,
        from: &[u8],
        hash: Option<u64>,
    ) -> Result<Option<(Vec<u8>, MemValue)>> {
        // A lower `rank` is a newer level and wins ties.
        let gate = self.read_gate.read();
        let mut cands: Vec<(Vec<u8>, MemValue, u64)> = Vec::new();
        let mut rank = 0u64;

        let active = self.active.read().clone();
        if let Some((k, v)) = active.seek_cf(cf, from) {
            cands.push((k, v, rank));
        }
        rank += 1;
        {
            let imm = self.immutable.lock();
            for m in imm.iter().rev() {
                if let Some((k, v)) = m.seek_cf(cf, from) {
                    cands.push((k, v, rank));
                }
                rank += 1;
            }
        }
        let ssts = self.sstables.read().clone();
        drop(gate);
        for s in ssts.iter().rev().filter(|s| hash.is_none_or(|h| s.may_contain(h))) {
            if let Some((k, v)) = s.seek(cf, from)? {
                cands.push((k, v, rank));
            }
            rank += 1;
        }
        Ok(cands
            .into_iter()
            .min_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)))
            .map(|(k, v, _)| (k, v)))
    }

    /// Every live entry in `[start, end)`; an empty `end` is unbounded. Writes to the range must be
    /// paused, because the levels are read without the read gate.
    fn range_cf(&self, cf: Cf, start: &[u8], end: &[u8]) -> Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        let (ssts, memtables) = {
            let _gate = self.read_gate.read();
            let ssts = self.sstables.read().clone();
            let mut memtables = self.immutable.lock().clone();
            memtables.push(self.active.read().clone());
            (ssts, memtables)
        };

        let mut merged = BTreeMap::new();
        for s in ssts.iter() {
            merged.extend(s.range(cf, start, end)?);
        }
        for m in memtables {
            merged.extend(m.range_cf(cf, start, end));
        }
        Ok(merged.into_iter().filter_map(|(k, v)| Some((k, v.into_present()?))).collect())
    }

    fn rotate(&self, wal: &mut WalWriter, frozen: Arc<Memtable>) {
        {
            // Under the gate, so readers never miss the frozen memtable.
            let _gate = self.read_gate.write();
            *self.active.write() = Arc::new(Memtable::new());
            self.immutable.lock().push(frozen);
        }
        let n = self.next_seg.fetch_add(1, Ordering::SeqCst);
        // On failure, keep appending to the old segment. Recovery replays both.
        if let Ok(w) = WalWriter::create(self.segment_path(n)) {
            sync_dir(&self.opts.data_dir);
            *wal = w;
        }
    }

    /// Stops at a failure and retries at the next rotation. Skipping a memtable would mark its
    /// writes as flushed.
    fn flush_frozen(&self) -> Result<()> {
        loop {
            let Some(oldest) = self.immutable.lock().first().cloned() else { return Ok(()) };
            self.flush_memtable(oldest)?;
        }
    }

    /// Only valid once no frozen memtable is left.
    fn remove_flushed_segments(&self) {
        let wal = self.wal.lock();
        for (_, path) in list_numbered(&self.opts.data_dir, ".wal").unwrap_or_default() {
            if path != wal.path() {
                let _ = std::fs::remove_file(path); // recovery deletes any left behind
            }
        }
    }

    /// The SSTable becomes readable before the memtable is dropped, so readers never see a gap.
    fn flush_memtable(&self, frozen: Arc<Memtable>) -> Result<()> {
        if !frozen.is_empty() {
            let n = self.next_sst.fetch_add(1, Ordering::SeqCst);
            let path = self.sst_path(n);
            write_sst(&path, &frozen)?; // slow I/O, so outside the gate
            let reader = Arc::new(SstReader::open(&path, n)?);
            let _gate = self.read_gate.write();
            let mut sstables = self.sstables.write();
            Arc::make_mut(&mut *sstables).push(reader);
            self.last_flushed_seq.fetch_max(frozen.max_seq(), Ordering::SeqCst);
        }
        self.persist_manifest()?;
        let _gate = self.read_gate.write();
        let mut imm = self.immutable.lock();
        if let Some(pos) = imm.iter().position(|m| Arc::ptr_eq(m, &frozen)) {
            imm.remove(pos);
        }
        Ok(())
    }

    fn persist_manifest(&self) -> Result<()> {
        let _g = self.manifest_lock.lock();
        // One lock for both: a flush in between would count as done with its file missing.
        let m = {
            let sstables = self.sstables.read();
            Manifest {
                last_flushed_seq: self.last_flushed_seq.load(Ordering::SeqCst),
                sstables: sstables.iter().map(|s| s.file_no()).collect(),
            }
        };
        m.store(&self.opts.data_dir)
    }

    /// Replace the SSTables at `run` with one merged file. Returns `false` if the engine is closing.
    ///
    /// The old files go only once the manifest no longer lists them. Readers may still have them
    /// open, which is fine.
    fn compact(&self, run: Range<usize>) -> Result<bool> {
        let old = self.sstables.read()[run.clone()].to_vec();
        let n = self.next_sst.fetch_add(1, Ordering::SeqCst);
        let path = self.sst_path(n);
        let cutoff = self.version_cutoff.get().map(|c| c.as_ref());
        let merged = merge(&old, &path, run.start == 0, cutoff, &self.stopping);
        if !matches!(merged, Ok(true)) {
            let _ = std::fs::remove_file(&path);
            return merged;
        }
        let reader = Arc::new(SstReader::open(&path, n)?);
        {
            // A flush only adds files at the end, so `run` still names the same ones.
            let _gate = self.read_gate.write();
            Arc::make_mut(&mut *self.sstables.write()).splice(run, [reader]);
        }
        sync_dir(&self.opts.data_dir);
        self.persist_manifest()?;
        for s in &old {
            let _ = std::fs::remove_file(self.sst_path(s.file_no()));
        }
        Ok(true)
    }

    fn get_cf(&self, cf: Cf, key: &[u8]) -> Result<Option<Vec<u8>>> {
        // Held until the SSTable list is taken, so no batch applies mid-read.
        let gate = self.read_gate.read();
        let active = self.active.read().clone();
        if let Some(v) = active.get_cf(cf, key) {
            return Ok(v.into_present());
        }
        {
            let imm = self.immutable.lock();
            for m in imm.iter().rev() {
                if let Some(v) = m.get_cf(cf, key) {
                    return Ok(v.into_present());
                }
            }
        }
        let ssts = self.sstables.read().clone();
        drop(gate);
        let hash = key_hash(cf, key);
        for sst in ssts.iter().rev().filter(|s| s.may_contain(hash)) {
            if let Some(v) = sst.get(cf, key)? {
                return Ok(v.into_present());
            }
        }
        Ok(None)
    }
}

fn fail_group(mut results: Vec<Result<u64>>, len: usize, why: &str) -> Vec<Result<u64>> {
    for r in results.iter_mut().filter(|r| r.is_ok()) {
        *r = Err(Error::corruption(why));
    }
    results.resize_with(len, || Err(Error::corruption(why)));
    results
}

fn parse_numbered(path: &Path, ext: &str) -> Option<u64> {
    path.file_name()?.to_str()?.strip_suffix(ext)?.parse::<u64>().ok()
}

fn list_numbered(dir: &Path, ext: &str) -> Result<Vec<(u64, PathBuf)>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if let Some(n) = parse_numbered(&path, ext) {
            out.push((n, path));
        }
    }
    out.sort_by_key(|(n, _)| *n);
    Ok(out)
}

/// CFs go in id order with a CF-id key prefix, so the whole file is sorted.
fn write_sst(path: &Path, mem: &Memtable) -> Result<()> {
    let mut w = SstWriter::create(path)?;
    for cf in Cf::ALL {
        for (k, v) in mem.iter_cf(cf) {
            w.add(cf, &k, &v.encode())?;
        }
    }
    w.finish()
}

fn build_resolve_batch(spec: &ResolveSpec, is_primary: bool) -> WriteBatch {
    let mut b = WriteBatch::new();
    match spec.action {
        ResolveAction::Commit(commit_ts) => {
            b.put(
                Cf::Write,
                crate::keys::encode_data_key(&spec.key, commit_ts),
                crate::keys::encode_write_value(spec.start_ts).to_vec(),
            );
            b.delete(Cf::Lock, spec.key.clone());
        }
        ResolveAction::Rollback => {
            b.delete(Cf::Lock, spec.key.clone());
            let data_key = crate::keys::encode_data_key(&spec.key, spec.start_ts);
            if is_primary {
                b.put(Cf::Default, data_key, ROLLED_BACK.to_vec());
            } else {
                b.delete(Cf::Default, data_key);
            }
        }
    }
    b
}

fn build_prewrite_batch(spec: &PrewriteSpec) -> WriteBatch {
    let mut b = WriteBatch::new();
    b.put(Cf::Default, crate::keys::encode_data_key(&spec.key, spec.start_ts), spec.value.clone());
    let lock = Lock {
        primary: spec.primary.clone(),
        start_ts: spec.start_ts,
        ttl: spec.ttl,
        kind: spec.kind,
    };
    b.put(Cf::Lock, spec.key.clone(), lock.encode());
    b
}

fn run_committer(core: Arc<Core>, rx: Receiver<Request>) {
    loop {
        let deadline = core.unsynced_since.lock().map(|t| t + MAX_UNSYNCED);
        let first = match deadline {
            Some(at) => rx.recv_deadline(at),
            None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
        };
        let mut group = match first {
            Ok(r) => vec![r],
            Err(RecvTimeoutError::Timeout) => Vec::new(), // the empty group flushes what is overdue
            Err(RecvTimeoutError::Disconnected) => break, // the engine was dropped
        };
        while group.len() < MAX_GROUP {
            match rx.try_recv() {
                Ok(r) => group.push(r),
                Err(_) => break,
            }
        }
        let results = core.process_group(&group);
        for (req, res) in group.into_iter().zip(results) {
            let _ = req.ack.send(res);
        }
    }
}

/// Stops for good on an error: a damaged file would fail every retry, and the engine works without
/// compaction.
fn run_compactor(core: Arc<Core>, wake: Receiver<()>) {
    loop {
        let sizes: Vec<u64> = core.sstables.read().iter().map(|s| s.size()).collect();
        let done = match pick(&sizes) {
            Some(run) => core.compact(run),
            None => wake.recv().map(|()| true).map_err(|_| Error::corruption("wake channel closed")),
        };
        if let Err(e) = &done {
            eprintln!("compaction stopped, SSTables will pile up until a restart: {e}");
        }
        if !matches!(done, Ok(true)) || core.stopping.load(Ordering::SeqCst) {
            return;
        }
    }
}

/// Dropping it finishes queued writes, abandons a running merge, and joins both threads.
pub struct Engine {
    core: Arc<Core>,
    submit: Option<Sender<Request>>,
    committer: Option<JoinHandle<()>>,
    compactor: Option<JoinHandle<()>>,
    sync: bool,
    /// Keeps the committer's owner alive for a [`without_sync`](Engine::without_sync) handle.
    _owner: Option<Arc<Engine>>,
}

impl Engine {
    /// Open or create the engine at `opts.data_dir` and recover every acknowledged write: load the
    /// manifest and its SSTables, then replay the WAL past `last_flushed_seq`.
    pub fn open(opts: Options) -> Result<Engine> {
        std::fs::create_dir_all(&opts.data_dir)?;
        let dir = opts.data_dir.clone();
        let manifest = Manifest::load(&dir)?;
        let last_flushed = manifest.last_flushed_seq;

        let mut sstables = Vec::with_capacity(manifest.sstables.len());
        let mut max_sst_no = 0u64;
        for &n in &manifest.sstables {
            sstables.push(Arc::new(SstReader::open(dir.join(format!("{n:020}.sst")), n)?));
            max_sst_no = max_sst_no.max(n);
        }

        let active = Arc::new(Memtable::new());
        let segments = list_numbered(&dir, ".wal")?;
        let mut max_seq = last_flushed;
        let mut max_seg_no = 0u64;
        let mut reclaimable_segs: Vec<PathBuf> = Vec::new();
        for (segno, path) in &segments {
            max_seg_no = max_seg_no.max(*segno);
            let mut reader = WalReader::open(path)?;
            let mut has_live = false;
            while let Some((seq, payload)) = reader.next_record() {
                max_seq = max_seq.max(seq);
                if seq > last_flushed {
                    has_live = true;
                    let batch = WriteBatch::decode(&payload)
                        .ok_or_else(|| Error::corruption("WAL batch decode failed"))?;
                    active.apply(seq, &batch);
                }
            }
            if !has_live {
                reclaimable_segs.push(path.clone());
            }
        }

        // Records appended after a torn tail would never be replayed.
        let new_seg = max_seg_no + 1;
        let wal = WalWriter::create(dir.join(format!("{new_seg:020}.wal")))?;
        sync_dir(&dir);

        for p in reclaimable_segs {
            let _ = std::fs::remove_file(p);
        }
        for (n, path) in list_numbered(&dir, ".sst")? {
            if !manifest.sstables.contains(&n) {
                let _ = std::fs::remove_file(path);
            }
        }

        let (wake_compactor, woken) = bounded(1);
        let core = Arc::new(Core {
            opts,
            active: RwLock::new(active),
            immutable: Mutex::new(Vec::new()),
            sstables: RwLock::new(Arc::new(sstables)),
            wal: Mutex::new(wal),
            seq: AtomicU64::new(max_seq),
            last_flushed_seq: AtomicU64::new(last_flushed),
            wal_failed: AtomicBool::new(false),
            unsynced_since: Mutex::new(None),
            next_seg: AtomicU64::new(new_seg + 1),
            next_sst: AtomicU64::new(max_sst_no + 1),
            manifest_lock: Mutex::new(()),
            read_gate: RwLock::new(()),
            version_cutoff: OnceLock::new(),
            wake_compactor,
            stopping: AtomicBool::new(false),
        });
        let (tx, rx) = unbounded();
        let committer = {
            let core = core.clone();
            thread::spawn(move || run_committer(core, rx))
        };
        let compactor = core.opts.compaction.then(|| {
            let core = core.clone();
            thread::spawn(move || run_compactor(core, woken))
        });
        Ok(Engine { core, submit: Some(tx), committer: Some(committer), compactor, sync: true, _owner: None })
    }

    /// A handle whose writes are acked before they are durable. Only for a caller that can redo
    /// them after a crash, as Raft does from its own log.
    pub fn without_sync(engine: &Arc<Engine>) -> Engine {
        Engine {
            core: engine.core.clone(),
            submit: engine.submit.clone(),
            committer: None,
            compactor: None,
            sync: false,
            _owner: Some(engine.clone()),
        }
    }

    /// Let merges drop versions of a key that are older than its newest one at or before the cutoff.
    /// Set at most once. Only for keys whose values and commits share one timestamp and whose
    /// readers want just the newest version.
    pub fn set_version_cutoff(&self, cutoff: impl Fn(&[u8]) -> Option<u64> + Send + Sync + 'static) {
        let _ = self.core.version_cutoff.set(Box::new(cutoff));
    }

    /// Make every write acked so far durable.
    pub fn sync(&self) -> Result<()> {
        self.request(Op::Sync, true).map(|_| ())
    }

    fn submit(&self, op: Op) -> Result<u64> {
        self.request(op, self.sync)
    }

    fn request(&self, op: Op, sync: bool) -> Result<u64> {
        let (ack_tx, ack_rx) = bounded(1);
        self.submit
            .as_ref()
            .expect("engine is open")
            .send(Request { op, sync, ack: ack_tx })
            .map_err(|_| Error::corruption("engine committer stopped"))?;
        ack_rx
            .recv()
            .map_err(|_| Error::corruption("committer dropped ack"))?
    }

    pub fn newest_commit_ts(&self, key: &[u8]) -> Result<Option<u64>> {
        self.core.newest_commit_ts(key)
    }

    pub(crate) fn newest_commit(&self, key: &[u8], max_ts: u64) -> Result<Option<(u64, u64)>> {
        self.core.newest_commit(key, max_ts)
    }

    pub fn write(&self, batch: WriteBatch) -> Result<u64> {
        if batch.is_empty() {
            return Ok(self.core.seq.load(Ordering::SeqCst));
        }
        self.submit(Op::Write(batch))
    }

    pub fn prewrite_one(
        &self,
        key: &[u8],
        value: &crate::keys::Value,
        primary: &[u8],
        start_ts: u64,
        ttl: u64,
    ) -> Result<u64> {
        let kind = match value {
            crate::keys::Value::Put(_) => LockKind::Put,
            crate::keys::Value::Delete => LockKind::Delete,
        };
        self.submit(Op::Prewrite(PrewriteSpec {
            key: key.to_vec(),
            value: value.encode(),
            primary: primary.to_vec(),
            start_ts,
            ttl,
            kind,
        }))
    }

    /// Does nothing and returns `false` unless the lock still belongs to `start_ts`.
    pub fn resolve_commit(&self, key: &[u8], start_ts: u64, commit_ts: u64) -> Result<bool> {
        let seq = self.submit(Op::Resolve(ResolveSpec {
            key: key.to_vec(),
            start_ts,
            action: ResolveAction::Commit(commit_ts),
        }))?;
        Ok(seq != 0)
    }

    /// Does nothing unless the lock still belongs to `start_ts`.
    pub fn resolve_rollback(&self, key: &[u8], start_ts: u64) -> Result<()> {
        self.submit(Op::Resolve(ResolveSpec {
            key: key.to_vec(),
            start_ts,
            action: ResolveAction::Rollback,
        }))?;
        Ok(())
    }

    pub fn get_cf_raw(&self, cf: Cf, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.core.get_cf(cf, key)
    }

    pub fn seek_cf_raw(&self, cf: Cf, from: &[u8], end: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        self.core.seek_cf(cf, from, end)
    }

    /// See `Core::range_cf`: nothing may write to the range meanwhile.
    pub fn range_cf_raw(&self, cf: Cf, start: &[u8], end: &[u8]) -> Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        self.core.range_cf(cf, start, end)
    }

    pub fn options(&self) -> &Options {
        &self.core.opts
    }

    pub fn last_seq(&self) -> u64 {
        self.core.seq.load(Ordering::SeqCst)
    }

    pub fn last_flushed_seq(&self) -> u64 {
        self.core.last_flushed_seq.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn compact(&self, run: Range<usize>) -> Result<bool> {
        self.core.compact(run)
    }

    pub fn sstable_count(&self) -> usize {
        self.core.sstables.read().len()
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // Closing the channel lets the committer drain the queue and exit.
        self.submit.take();
        if let Some(h) = self.committer.take() {
            let _ = h.join();
        }
        if let Some(h) = self.compactor.take() {
            self.core.stopping.store(true, Ordering::SeqCst);
            let _ = self.core.wake_compactor.try_send(());
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::Value;
    use crate::options::FsyncMode;
    use crate::sstable::writer::{FOOTER_LEN, FOOTER_MAGIC_V1};
    use crate::batch::WriteBatch;

    fn open_tmp() -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().unwrap();
        let eng = Engine::open(Options::new(dir.path())).unwrap();
        (dir, eng)
    }

    #[test]
    fn put_get_delete_raw() {
        let (_d, eng) = open_tmp();
        let mut b = WriteBatch::new();
        b.put(Cf::Default, b"k1".to_vec(), b"v1".to_vec());
        b.put(Cf::Lock, b"k1".to_vec(), b"lock".to_vec());
        assert_eq!(eng.write(b).unwrap(), 1);

        assert_eq!(eng.get_cf_raw(Cf::Default, b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(eng.get_cf_raw(Cf::Lock, b"k1").unwrap(), Some(b"lock".to_vec()));
        assert_eq!(eng.get_cf_raw(Cf::Write, b"k1").unwrap(), None);

        let mut b2 = WriteBatch::new();
        b2.delete(Cf::Lock, b"k1".to_vec());
        assert_eq!(eng.write(b2).unwrap(), 2);

        assert_eq!(eng.get_cf_raw(Cf::Lock, b"k1").unwrap(), None);
        assert_eq!(eng.get_cf_raw(Cf::Default, b"k1").unwrap(), Some(b"v1".to_vec()));
    }

    #[test]
    fn concurrent_writers_get_unique_monotonic_seqs() {
        let dir = tempfile::tempdir().unwrap();
        let eng = Arc::new(Engine::open(Options::new(dir.path())).unwrap());
        let mut handles = vec![];
        for i in 0..16u64 {
            let eng = eng.clone();
            handles.push(thread::spawn(move || {
                let mut b = WriteBatch::new();
                b.put(Cf::Default, format!("k{i}").into_bytes(), b"v".to_vec());
                eng.write(b).unwrap()
            }));
        }
        let mut seqs: Vec<u64> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        seqs.sort_unstable();
        seqs.dedup();
        assert_eq!(seqs.len(), 16, "every writer gets a unique seq");
        assert_eq!(eng.last_seq(), 16);
    }

    #[test]
    fn flush_persists_and_reads_back_from_sstables() {
        let dir = tempfile::tempdir().unwrap();
        let eng = Engine::open(Options::new(dir.path()).with_memtable_threshold(256).with_compaction(false)).unwrap();
        for i in 0..200u64 {
            let mut b = WriteBatch::new();
            b.put(Cf::Default, format!("key{i:04}").into_bytes(), vec![b'x'; 32]);
            eng.write(b).unwrap();
        }
        assert!(eng.sstable_count() > 1, "expected multiple SSTables");
        assert!(eng.last_flushed_seq() > 0);

        for i in 0..200u64 {
            assert_eq!(
                eng.get_cf_raw(Cf::Default, format!("key{i:04}").as_bytes()).unwrap(),
                Some(vec![b'x'; 32]),
                "key{i} lost after flush"
            );
        }

        let m = Manifest::load(dir.path()).unwrap();
        assert_eq!(m.sstables.len(), eng.sstable_count());
        assert_eq!(m.last_flushed_seq, eng.last_flushed_seq());
    }

    #[test]
    fn tombstone_in_sstable_shadows_older_sstable() {
        let dir = tempfile::tempdir().unwrap();
        let eng = Engine::open(Options::new(dir.path()).with_memtable_threshold(64)).unwrap();

        let mut b = WriteBatch::new();
        b.put(Cf::Default, b"k".to_vec(), b"v".to_vec());
        b.put(Cf::Default, b"filler1".to_vec(), vec![b'a'; 64]); // force a flush
        eng.write(b).unwrap();

        let mut b2 = WriteBatch::new();
        b2.delete(Cf::Default, b"k".to_vec());
        b2.put(Cf::Default, b"filler2".to_vec(), vec![b'b'; 64]); // force another flush
        eng.write(b2).unwrap();

        assert!(eng.sstable_count() >= 2);
        assert_eq!(eng.get_cf_raw(Cf::Default, b"k").unwrap(), None, "newer tombstone must win");
    }

    fn commit(eng: &Engine, key: &[u8], commit_ts: u64, value: &[u8]) {
        let mut b = WriteBatch::new();
        b.put(Cf::Default, encode_data_key(key, commit_ts - 1), Value::Put(value.to_vec()).encode());
        b.put(Cf::Write, encode_data_key(key, commit_ts), (commit_ts - 1).to_be_bytes().to_vec());
        eng.write(b).unwrap();
    }

    fn small_engine(dir: &Path, compaction: bool) -> Engine {
        let opts = Options::new(dir)
            .with_memtable_threshold(1024)
            .with_fsync_mode(FsyncMode::None)
            .with_compaction(compaction);
        Engine::open(opts).unwrap()
    }

    /// Rewrite an SSTable in the first format, which had no filter.
    fn strip_filter(path: &Path) {
        let file = std::fs::read(path).unwrap();
        let footer = &file[file.len() - FOOTER_LEN..];
        let index_offset = u64::from_be_bytes(footer[..8].try_into().unwrap()) as usize;
        let index_len = u32::from_be_bytes(footer[8..12].try_into().unwrap()) as usize;
        let mut old = file[..index_offset + index_len].to_vec();
        old.extend_from_slice(&footer[..12]);
        old.extend_from_slice(&FOOTER_MAGIC_V1.to_be_bytes());
        std::fs::write(path, old).unwrap();
    }

    /// Checked against a map, before and after a restart that merges the files, half of which are in
    /// the older format.
    #[test]
    fn version_reads_match_a_model_across_sstables_and_file_formats() {
        let dir = tempfile::tempdir().unwrap();
        let mut model = BTreeMap::new();
        let mut seed = 7u64;
        let mut random = |below: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % below
        };
        let keys: Vec<Vec<u8>> =
            (0..40).map(|i| format!("k{i}").into_bytes()).chain([b"k1\0".to_vec()]).collect();

        let mut check = |eng: &Engine, model: &BTreeMap<(usize, u64), Vec<u8>>| {
            for _ in 0..2000 {
                let (k, ts) = (random(41) as usize, random(1100));
                let want = model.range((k, 0)..=(k, ts)).next_back();
                let newest = eng.newest_commit(&keys[k], ts).unwrap();
                assert_eq!(newest.map(|(ts, _)| ts), want.map(|((_, ts), _)| *ts), "key {k} at {ts}");
                assert_eq!(eng.mvcc_get(&keys[k], ts).unwrap().as_ref(), want.map(|(_, v)| v));
            }
            assert_eq!(eng.mvcc_get(b"absent", 1100).unwrap(), None);
        };

        let eng = small_engine(dir.path(), false);
        let mut state = 99u64;
        for ts in 1..1000u64 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let k = ((state >> 33) % 40 + (state >> 60 == 0) as u64) as usize;
            commit(&eng, &keys[k], ts, &ts.to_be_bytes());
            model.insert((k, ts), ts.to_be_bytes().to_vec());
            if ts % 5 == 0 {
                let gone = model.keys().nth((state >> 40) as usize % model.len()).copied().unwrap();
                let mut b = WriteBatch::new();
                b.delete(Cf::Write, encode_data_key(&keys[gone.0], gone.1));
                eng.write(b).unwrap();
                model.remove(&gone);
            }
        }
        assert!(eng.sstable_count() > 20);
        check(&eng, &model);
        drop(eng);

        for (n, path) in list_numbered(dir.path(), ".sst").unwrap() {
            if n % 2 == 0 {
                strip_filter(&path);
            }
        }
        let eng = small_engine(dir.path(), true);
        check(&eng, &model);
        while eng.sstable_count() > 1 {
            thread::sleep(Duration::from_millis(1));
        }
        check(&eng, &model);
    }

    #[test]
    fn filters_skip_other_keys_and_damage_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.sst");
        let mem = Memtable::new();
        let mut b = WriteBatch::new();
        b.put(Cf::Lock, b"here".to_vec(), b"v".to_vec());
        mem.apply(1, &b);
        write_sst(&path, &mem).unwrap();

        let sst = SstReader::open(&path, 1).unwrap();
        assert!(sst.may_contain(key_hash(Cf::Lock, b"here")));
        assert!(!sst.may_contain(key_hash(Cf::Lock, b"absent")));

        let mut file = std::fs::read(&path).unwrap();
        let in_filter = file.len() - FOOTER_LEN - 5;
        file[in_filter] ^= 1;
        std::fs::write(&path, file).unwrap();
        assert!(matches!(SstReader::open(&path, 1), Err(Error::Corruption(_))));
    }

    /// Taking the SSTable list before searching the memtables would miss what a flush moved.
    #[test]
    fn reads_never_miss_a_commit_while_memtables_flush() {
        reads_never_miss_a_commit(false);
    }

    #[test]
    fn reads_never_miss_a_commit_while_sstables_merge() {
        reads_never_miss_a_commit(true);
    }

    fn reads_never_miss_a_commit(compaction: bool) {
        const COMMITS: u64 = 1000;
        let dir = tempfile::tempdir().unwrap();
        let eng = small_engine(dir.path(), compaction);
        let committed = AtomicU64::new(0);
        thread::scope(|s| {
            for r in 0..4u64 {
                let (eng, committed) = (&eng, &committed);
                s.spawn(move || {
                    let mut back = r;
                    loop {
                        let last = committed.load(Ordering::SeqCst);
                        back = (back + 1) % 12;
                        if last > back {
                            let ts = last - back;
                            let key = (ts % 50).to_be_bytes();
                            let value = eng.get_cf_raw(Cf::Default, &encode_data_key(&key, ts - 1));
                            assert!(value.unwrap().is_some(), "the value of commit {ts} is missing");
                            let got = eng.mvcc_get(&key, ts).unwrap();
                            assert_eq!(got, Some(ts.to_be_bytes().to_vec()), "commit {ts}");
                        }
                        if last == COMMITS {
                            break;
                        }
                    }
                });
            }
            for ts in 1..=COMMITS {
                commit(&eng, &(ts % 50).to_be_bytes(), ts, &ts.to_be_bytes());
                committed.store(ts, Ordering::SeqCst);
            }
        });
        assert_eq!(eng.sstable_count() > 20, !compaction);
    }

    #[test]
    fn closing_abandons_a_merge() {
        let dir = tempfile::tempdir().unwrap();
        let eng = small_engine(dir.path(), false);
        (1..100).for_each(|ts| commit(&eng, b"k", ts, b"v"));
        let files = eng.sstable_count();
        eng.core.stopping.store(true, Ordering::SeqCst);
        assert!(!eng.core.compact(0..files).unwrap());
        assert_eq!(eng.sstable_count(), files);
        assert_eq!(list_numbered(dir.path(), ".sst").unwrap().len(), files);
    }
}

//! MVCC snapshot reads and Percolator lock resolution.
//!
//! A read at `read_ts` takes three steps:
//!
//! 1. Lock CF: a lock with `start_ts <= read_ts` could hide a commit in this snapshot, so [resolve
//!    it](Engine::resolve_lock) and retry.
//! 2. Write CF: find the newest commit with `commit_ts <= read_ts`, which gives a `start_ts`.
//! 3. Default CF: read the value at `(key, start_ts)`.
//!
//! Resolving a leftover lock means asking its primary: roll the key forward if the primary
//! committed, back if the transaction is dead, or wait if it is still alive. Crash recovery of
//! transactions needs nothing else.

use crate::db::Engine;
use crate::error::{Error, Result};
use crate::keys::{decode_write_value, encode_data_key, version_of_same_key, Cf, Lock, Value};

/// A transaction's fate, as decided by its primary key. The primary may be in another region, so
/// this is also what a `CheckTxnStatus` RPC returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    /// Committed at this `commit_ts`: roll the key forward.
    Committed(u64),
    /// No live lock and no commit record: roll the key back.
    RolledBack,
    /// The primary is still locked: wait. `ttl` is its absolute expiry timestamp.
    Locked { ttl: u64 },
}

/// A read view at a fixed timestamp.
pub struct Snapshot<'a> {
    engine: &'a Engine,
    read_ts: u64,
}

impl<'a> Snapshot<'a> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.engine.mvcc_get(key, self.read_ts)
    }
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }
}

impl Engine {
    pub fn snapshot(&self, read_ts: u64) -> Snapshot<'_> {
        Snapshot { engine: self, read_ts }
    }

    /// The value committed for `user_key` as of `read_ts`. `None` if there is no visible version or
    /// it is a tombstone. Resolves leftover locks, which writes to the engine.
    pub fn mvcc_get(&self, user_key: &[u8], read_ts: u64) -> Result<Option<Vec<u8>>> {
        for _ in 0..8 {
            let Some(lock_bytes) = self.get_cf_raw(Cf::Lock, user_key)? else {
                break;
            };
            let lock = Lock::decode(&lock_bytes).ok_or_else(|| Error::corruption("lock decode"))?;
            if lock.start_ts > read_ts {
                break; // started after our snapshot, so invisible to us
            }
            self.resolve_lock(user_key, &lock, read_ts)?;
        }
        self.read_committed(user_key, read_ts)
    }

    /// Like [`mvcc_get`](Self::mvcc_get) but never writes: a lock with `start_ts <= read_ts`
    /// returns `Err(KeyIsLocked)` for the caller to retry. Replicated reads must use this.
    /// Resolving a lock is a write, and a write outside Raft would make replicas diverge.
    pub fn mvcc_get_unresolved(&self, user_key: &[u8], read_ts: u64) -> Result<Option<Vec<u8>>> {
        if let Some(lock_bytes) = self.get_cf_raw(Cf::Lock, user_key)? {
            let lock = Lock::decode(&lock_bytes).ok_or_else(|| Error::corruption("lock decode"))?;
            if lock.start_ts <= read_ts {
                return Err(Error::KeyIsLocked(format!(
                    "key locked by txn {} (a replicated read won't resolve it)",
                    lock.start_ts
                )));
            }
        }
        self.read_committed(user_key, read_ts)
    }

    /// Steps 2 and 3 of a read. The caller has already dealt with any shadowing lock.
    pub(crate) fn read_committed(&self, user_key: &[u8], read_ts: u64) -> Result<Option<Vec<u8>>> {
        let seek = encode_data_key(user_key, read_ts);
        let Some((wkey, start_ts_bytes)) = self.seek_cf_raw(Cf::Write, &seek)? else {
            return Ok(None);
        };
        if version_of_same_key(&wkey, &seek).is_none() {
            return Ok(None);
        }
        let start_ts =
            decode_write_value(&start_ts_bytes).ok_or_else(|| Error::corruption("write-cf value"))?;

        match self.get_cf_raw(Cf::Default, &encode_data_key(user_key, start_ts))? {
            Some(val_bytes) => {
                let v = Value::decode(&val_bytes).ok_or_else(|| Error::corruption("default-cf value"))?;
                Ok(v.into_option())
            }
            None => Ok(None), // commit record without data; should not happen
        }
    }

    /// The fate of the transaction that owns `primary` at `start_ts`. If its lock has expired, this
    /// rolls the primary back first, so the verdict is durable before anyone acts on it.
    pub fn check_txn_status(&self, primary: &[u8], start_ts: u64, now_ts: u64) -> Result<TxnStatus> {
        let primary_lock = match self.get_cf_raw(Cf::Lock, primary)? {
            Some(b) => Some(Lock::decode(&b).ok_or_else(|| Error::corruption("primary lock decode"))?),
            None => None,
        };

        if let Some(plock) = &primary_lock {
            if plock.start_ts == start_ts {
                if now_ts > plock.ttl {
                    self.roll_back(primary, start_ts)?;
                    return Ok(TxnStatus::RolledBack);
                }
                return Ok(TxnStatus::Locked { ttl: plock.ttl });
            }
        }

        // Not locked by this transaction, so it either committed or aborted.
        match self.find_commit_ts(primary, start_ts)? {
            Some(commit_ts) => Ok(TxnStatus::Committed(commit_ts)),
            None => Ok(TxnStatus::RolledBack),
        }
    }

    /// Like [`check_txn_status`](Self::check_txn_status) but never writes. A lock held by
    /// `start_ts` is [`TxnStatus::Locked`] even if its TTL has expired. The caller decides on
    /// expiry, because in a replicated region the rollback must go through Raft.
    pub fn check_txn_status_peek(&self, primary: &[u8], start_ts: u64) -> Result<TxnStatus> {
        if let Some(b) = self.get_cf_raw(Cf::Lock, primary)? {
            let plock = Lock::decode(&b).ok_or_else(|| Error::corruption("primary lock decode"))?;
            if plock.start_ts == start_ts {
                return Ok(TxnStatus::Locked { ttl: plock.ttl });
            }
        }
        match self.find_commit_ts(primary, start_ts)? {
            Some(commit_ts) => Ok(TxnStatus::Committed(commit_ts)),
            None => Ok(TxnStatus::RolledBack),
        }
    }

    /// Resolve a leftover lock on `key`. The primary must be in this engine; across regions, the
    /// caller asks the primary's region instead.
    pub(crate) fn resolve_lock(&self, key: &[u8], lock: &Lock, now_ts: u64) -> Result<()> {
        // Both rolls are idempotent and conditional, so this is also correct when `key` is the
        // primary.
        match self.check_txn_status(&lock.primary, lock.start_ts, now_ts)? {
            TxnStatus::Committed(commit_ts) => self.roll_forward(key, lock.start_ts, commit_ts)?,
            TxnStatus::RolledBack => self.roll_back(key, lock.start_ts)?,
            TxnStatus::Locked { ttl } => {
                return Err(Error::KeyIsLocked(format!(
                    "primary {:?} lock alive (ttl {ttl})",
                    lock.primary
                )));
            }
        }
        Ok(())
    }

    /// The `commit_ts` of the primary's commit record for `start_ts`, scanning newest to oldest.
    /// `None` if there is none (aborted or still pending).
    pub(crate) fn find_commit_ts(&self, primary: &[u8], start_ts: u64) -> Result<Option<u64>> {
        let newest = encode_data_key(primary, u64::MAX);
        let mut seek = newest.clone();
        loop {
            let Some((wkey, wval)) = self.seek_cf_raw(Cf::Write, &seek)? else {
                return Ok(None);
            };
            let Some(commit_ts) = version_of_same_key(&wkey, &newest) else {
                return Ok(None);
            };
            if decode_write_value(&wval) == Some(start_ts) {
                return Ok(Some(commit_ts));
            }
            // The next-older version is the smallest key greater than `wkey`.
            seek = wkey;
            seek.push(0);
        }
    }

    /// Commit `key`, only if its lock still belongs to `start_ts`.
    fn roll_forward(&self, key: &[u8], start_ts: u64, commit_ts: u64) -> Result<()> {
        self.resolve_commit(key, start_ts, commit_ts).map(|_| ())
    }

    /// Roll `key` back, only if its lock still belongs to `start_ts`.
    fn roll_back(&self, key: &[u8], start_ts: u64) -> Result<()> {
        self.resolve_rollback(key, start_ts)
    }
}

#[cfg(test)]
mod tests {
    use crate::db::Engine;
    use crate::error::Error;
    use crate::keys::Value;
    use crate::options::Options;

    #[test]
    fn unresolved_read_reports_a_lock_then_sees_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(Options::new(dir.path())).unwrap();

        e.prewrite_one(b"k", &Value::Put(b"v".to_vec()), b"k", 10, 1_000_000).unwrap();

        match e.mvcc_get_unresolved(b"k", 20) {
            Err(Error::KeyIsLocked(_)) => {}
            other => panic!("expected KeyIsLocked, got {other:?}"),
        }
        // A snapshot older than the lock is not blocked by it.
        assert_eq!(e.mvcc_get_unresolved(b"k", 5).unwrap(), None);

        e.resolve_commit(b"k", 10, 15).unwrap();
        assert_eq!(e.mvcc_get_unresolved(b"k", 20).unwrap(), Some(b"v".to_vec()));
    }
}

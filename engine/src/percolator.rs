//! Single-node Percolator transactions.
//!
//! A transaction is a set of [`Mutation`]s; the key of `mutations[0]` is its primary. Commit is
//! two-phase:
//!
//! * Prewrite every key, primary first: conflict-check, then write the value to the Default CF at
//!   `start_ts` and a lock to the Lock CF. Any conflict aborts.
//! * Commit: write the primary's Write record and drop its lock in one atomic batch. This is the
//!   linearization point. The secondaries are then rolled forward.
//!
//! A crash after the primary commits is harmless: a later reader finishes the secondaries through
//! lock resolution (see [`crate::mvcc`]).

use crate::db::Engine;
use crate::error::{Error, Result};
use crate::keys::Value;

#[derive(Debug, Clone)]
pub struct Mutation {
    pub key: Vec<u8>,
    pub value: Value,
}

impl Mutation {
    pub fn put(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Mutation {
        Mutation { key: key.into(), value: Value::Put(value.into()) }
    }
    pub fn delete(key: impl Into<Vec<u8>>) -> Mutation {
        Mutation { key: key.into(), value: Value::Delete }
    }
}

pub struct Transaction<'a> {
    engine: &'a Engine,
    start_ts: u64,
    primary: Vec<u8>,
    mutations: Vec<Mutation>,
}

impl<'a> Transaction<'a> {
    /// `mutations[0]` becomes the primary. Errors if `mutations` is empty.
    pub fn new(engine: &'a Engine, start_ts: u64, mutations: Vec<Mutation>) -> Result<Transaction<'a>> {
        let Some(first) = mutations.first() else {
            return Err(Error::invalid("transaction needs at least one mutation"));
        };
        let primary = first.key.clone();
        Ok(Transaction { engine, start_ts, primary, mutations })
    }

    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }
    pub fn primary(&self) -> &[u8] {
        &self.primary
    }

    /// Phase 1: prewrite all keys. On an error, rolls back the locks already taken and returns it.
    /// After a crash here, the locks are cleared by TTL-based lock resolution instead.
    pub fn prewrite(&self, ttl: u64) -> Result<()> {
        let mut acquired: Vec<Vec<u8>> = Vec::new();
        let mut result = Ok(());

        // Primary first, so a secondary lock always leads to a primary that was already prewritten.
        match self
            .engine
            .prewrite_one(&self.primary, &self.mutations[0].value, &self.primary, self.start_ts, ttl)
        {
            Ok(_) => acquired.push(self.primary.clone()),
            Err(e) => result = Err(e),
        }
        if result.is_ok() {
            for m in &self.mutations[1..] {
                match self.engine.prewrite_one(&m.key, &m.value, &self.primary, self.start_ts, ttl) {
                    Ok(_) => acquired.push(m.key.clone()),
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                }
            }
        }
        if result.is_err() {
            // Conditional rollback, so it never removes a lock another transaction has since taken.
            for k in &acquired {
                let _ = self.engine.resolve_rollback(k, self.start_ts);
            }
        }
        result
    }

    /// Phase 2a: commit the primary. This is the linearization point. Returns the timestamp it
    /// committed at, which is the earlier one if this is a repeat. Fails with `Conflict` if a
    /// reader has rolled the transaction back.
    pub fn commit_primary(&self, commit_ts: u64) -> Result<u64> {
        if self.engine.resolve_commit(&self.primary, self.start_ts, commit_ts)? {
            return Ok(commit_ts);
        }
        self.engine
            .find_commit_ts(&self.primary, self.start_ts)?
            .ok_or_else(|| Error::conflict("the transaction's lock expired and it was rolled back"))
    }

    /// Phase 2b: roll the secondaries forward. Acts only on locks that are still ours: a reader may
    /// have finished a secondary already, and another transaction may have re-locked it.
    pub fn finalize_secondaries(&self, commit_ts: u64) -> Result<()> {
        for m in &self.mutations {
            if m.key == self.primary {
                continue;
            }
            self.engine.resolve_commit(&m.key, self.start_ts, commit_ts)?;
        }
        Ok(())
    }

    /// Commit every key and return the timestamp, as [`commit_primary`](Self::commit_primary) does.
    pub fn commit(&self, commit_ts: u64) -> Result<u64> {
        let commit_ts = self.commit_primary(commit_ts)?;
        self.finalize_secondaries(commit_ts)?;
        Ok(commit_ts)
    }
}

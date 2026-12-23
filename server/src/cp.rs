//! Reads and writes on CP regions, through each region's Raft group.

use arcux_engine::{Cf, Lock, Mutation, TxnStatus, Value};
use arcux_rpc::kv::{self, KeyError};
use tonic::Status;

use crate::apply::committed_batch;
use crate::clock::TsoUnavailable;
use crate::raft_cmd::Command;
use crate::raft_group::{ProposeResult, RaftGroup, ReadResult};
use crate::wire::*;
use crate::{run_blocking, AppState};

impl AppState {
    /// The Raft group serving `key`, or `None` if this node hosts no group for the key's region.
    pub(crate) fn group_for(&self, key: &[u8]) -> Option<RaftGroup> {
        let mr = self.raft.as_ref()?;
        let region = self.regions.route(key)?;
        mr.group(region.id)
    }

    /// The Raft group serving every key in `keys`. They must share a region: a region's data may only
    /// change through its own log, or its replicas would drift apart.
    pub(crate) fn group_for_all<'a>(&self, mut keys: impl Iterator<Item = &'a Vec<u8>>) -> Result<RaftGroup, KeyError> {
        let first = keys.next().ok_or_else(|| invalid("no keys"))?;
        let region = self.regions.route(first).ok_or_else(|| region_stale(0))?;
        if !keys.all(|k| region.contains(k)) {
            return Err(invalid("the keys span regions; send each region its own part"));
        }
        self.group_for(first).ok_or_else(|| region_stale(0))
    }

    /// Replicate a single-key write through the Raft log as an already-committed batch, with no
    /// lock. It returns once the write is committed by a majority and applied on this leader.
    /// Returns `(commit_ts, error)`; `commit_ts` is 0 on error.
    pub(crate) async fn replicated_autocommit(
        &self,
        group: &RaftGroup,
        key: Vec<u8>,
        value: Value,
    ) -> Result<(u64, Option<KeyError>), Status> {
        if !group.is_leader() {
            return Ok((0, Some(not_leader(group.leader_id()))));
        }
        let clock = self.clock();
        let in_flight = self.in_flight.clone();
        // This path takes no lock, so register the write until it resolves. Otherwise a transaction
        // could read past it, write the same key, and silently overwrite it. Register at
        // `start_ts`, before asking for `commit_ts`, so no reader can get a later timestamp without
        // seeing the registration.
        let (commit_ts, data, guard) = run_blocking(move || {
            let start_ts = clock.now()?;
            let guard = in_flight.register(key.clone(), start_ts);
            let commit_ts = clock.now()?;
            let cmd = Command::Autocommit(committed_batch(&key, &value, start_ts, commit_ts));
            Ok::<_, TsoUnavailable>((commit_ts, cmd.encode(), guard))
        })
        .await??;
        match group.propose_guarded(data, Some(guard)).await {
            ProposeResult::Applied(Ok(())) => Ok((commit_ts, None)),
            ProposeResult::Applied(Err(e)) => Ok((0, Some(classify(e)?))),
            ProposeResult::NotLeader { leader_hint } => Ok((0, Some(not_leader(leader_hint)))),
            ProposeResult::Undetermined => Ok((0, Some(undetermined()))),
        }
    }

    /// Replicate a transaction prewrite. Conflicts are checked when the command applies on each
    /// replica. Returns the first key error, or `None` if every key was prewritten.
    pub(crate) async fn replicated_prewrite(
        &self,
        group: &RaftGroup,
        req: kv::PrewriteRequest,
    ) -> Result<Option<KeyError>, Status> {
        if !group.is_leader() {
            return Ok(Some(not_leader(group.leader_id())));
        }
        let mutations: Vec<Mutation> = req.mutations.iter().map(to_engine_mutation).collect();
        let cmd = Command::Prewrite {
            mutations,
            primary: req.primary,
            start_ts: req.start_ts,
            ttl: req.ttl,
        };
        match group.propose(cmd.encode()).await {
            ProposeResult::Applied(Ok(())) => Ok(None),
            ProposeResult::Applied(Err(e)) => Ok(Some(classify(e)?)),
            ProposeResult::NotLeader { leader_hint } => Ok(Some(not_leader(leader_hint))),
            ProposeResult::Undetermined => Ok(Some(undetermined())),
        }
    }

    /// Replicate a transaction commit. The leader picks `commit_ts` so that every replica commits
    /// at the same timestamp. Returns `(commit_ts, error)`; `commit_ts` is 0 on error.
    pub(crate) async fn replicated_commit(
        &self,
        group: &RaftGroup,
        req: kv::CommitRequest,
    ) -> Result<(u64, Option<KeyError>), Status> {
        if !group.is_leader() {
            return Ok((0, Some(not_leader(group.leader_id()))));
        }
        let clock = self.clock();
        let commit_ts = run_blocking(move || clock.now()).await??;
        let (primary, start_ts) = (req.primary.clone(), req.start_ts);
        let cmd = Command::Commit { primary: req.primary, keys: req.keys, start_ts, commit_ts };
        match group.propose(cmd.encode()).await {
            ProposeResult::Applied(Ok(())) => {
                // A repeated commit keeps its first timestamp, so report the recorded one.
                let engine = self.engine.clone();
                let status = run_blocking(move || engine.check_txn_status_peek(&primary, start_ts))
                    .await?
                    .map_err(|e| Status::internal(format!("commit: {e}")))?;
                match status {
                    TxnStatus::Committed(ts) => Ok((ts, None)),
                    _ => Err(Status::internal("commit applied but left no record")),
                }
            }
            ProposeResult::Applied(Err(e)) => Ok((0, Some(classify(e)?))),
            ProposeResult::NotLeader { leader_hint } => Ok((0, Some(not_leader(leader_hint)))),
            ProposeResult::Undetermined => Ok((0, Some(undetermined()))),
        }
    }

    /// Replicate a lock resolution: roll `keys` forward to `commit_ts`, or back if it is 0. Safe to
    /// retry, because each key is checked when the command applies.
    pub(crate) async fn replicated_resolve(
        &self,
        group: &RaftGroup,
        keys: Vec<Vec<u8>>,
        start_ts: u64,
        commit_ts: u64,
    ) -> Result<Option<KeyError>, Status> {
        if !group.is_leader() {
            return Ok(Some(not_leader(group.leader_id())));
        }
        let cmd = Command::Resolve { keys, start_ts, commit_ts };
        match group.propose(cmd.encode()).await {
            ProposeResult::Applied(Ok(())) => Ok(None),
            ProposeResult::Applied(Err(e)) => Ok(Some(classify(e)?)),
            ProposeResult::NotLeader { leader_hint } => Ok(Some(not_leader(leader_hint))),
            ProposeResult::Undetermined => Ok(Some(undetermined())),
        }
    }

    /// Report the fate of the transaction whose primary key is `primary`; `group` must be the
    /// primary's region. An expired lock is first rolled back through Raft, which prevents a late
    /// commit.
    pub(crate) async fn check_txn_status(
        &self,
        group: &RaftGroup,
        primary: Vec<u8>,
        start_ts: u64,
        now_ts: u64,
    ) -> Result<kv::CheckTxnStatusResponse, Status> {
        // The caller rolls keys forward or back on this answer, so it must be a linearizable read.
        if let ReadResult::NotLeader { leader_hint } = group.read_index().await {
            return Ok(check_status_err(not_leader(leader_hint)));
        }
        let engine = self.engine.clone();
        let p = primary.clone();
        let peek = run_blocking(move || engine.check_txn_status_peek(&p, start_ts))
            .await?
            .map_err(|e| Status::internal(format!("check_txn_status: {e}")))?;
        match peek {
            TxnStatus::Committed(commit_ts) => Ok(committed_status(commit_ts)),
            TxnStatus::Locked { ttl } if now_ts <= ttl => Ok(locked_status(ttl)),
            // Expired or already dead: roll back through the log, then look again. The rollback
            // does nothing if the transaction committed first, so the second look reports the true
            // fate.
            TxnStatus::Locked { .. } | TxnStatus::RolledBack => {
                match self.replicated_resolve(group, vec![primary.clone()], start_ts, 0).await? {
                    None => {}
                    Some(ke) => return Ok(check_status_err(ke)),
                }
                let engine = self.engine.clone();
                let settled = run_blocking(move || engine.check_txn_status_peek(&primary, start_ts))
                    .await?
                    .map_err(|e| Status::internal(format!("check_txn_status: {e}")))?;
                match settled {
                    TxnStatus::Committed(commit_ts) => Ok(committed_status(commit_ts)),
                    _ => Ok(rolled_back_status()),
                }
            }
        }
    }

    /// Describe `key`'s current lock as a `Locked` key-error. Resolving a lock is a write that must
    /// go through Raft, so the reader gets the primary and `start_ts` it needs to drive
    /// `ResolveLock`. `None` means the lock is already gone.
    pub(crate) async fn locked_key_error(&self, key: &[u8]) -> Result<Option<KeyError>, Status> {
        let engine = self.engine.clone();
        let (key, k) = (key.to_vec(), key.to_vec());
        let lock = run_blocking(move || engine.get_cf_raw(Cf::Lock, &k))
            .await?
            .map_err(|e| Status::internal(format!("lock read: {e}")))?;
        Ok(lock.and_then(|b| Lock::decode(&b)).map(|l| locked(key, l)))
    }

    /// Wait for any fast-path write in `[start, end)` that may belong in a read at `read_ts` but
    /// has not applied yet. After about 2 s it returns `unavailable`, and the caller should
    /// retry.
    pub(crate) async fn await_in_flight(&self, start: &[u8], end: &[u8], read_ts: u64) -> Result<(), Status> {
        if !self.in_flight.blocks_read(start, end, read_ts) {
            return Ok(());
        }
        for _ in 0..2000 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            if !self.in_flight.blocks_read(start, end, read_ts) {
                return Ok(());
            }
        }
        Err(Status::unavailable(
            "a write that belongs in this read's snapshot is still in flight — retry",
        ))
    }
}

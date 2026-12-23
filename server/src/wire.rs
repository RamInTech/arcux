//! Builders for the outcomes sent to clients, and conversions between wire and engine types.

use arcux_engine::{Error, Lock, Mutation};
use arcux_rpc::kv::key_error::Kind;
use arcux_rpc::kv::{self, KeyError, NotLeader, RegionStale};
use tonic::Status;

pub(crate) fn region_stale(new_epoch: u64) -> KeyError {
    KeyError { kind: Some(Kind::RegionStale(RegionStale { new_epoch })) }
}

pub(crate) fn invalid(why: &str) -> KeyError {
    KeyError { kind: Some(Kind::Invalid(why.to_string())) }
}

/// Build a `NotLeader` key-error, which clients retry on another node. `leader_hint` is the
/// leader's node id as `be64`, or empty if unknown.
pub(crate) fn not_leader(leader: Option<u64>) -> KeyError {
    let leader_hint = leader.map(|id| id.to_be_bytes().to_vec()).unwrap_or_default();
    KeyError { kind: Some(Kind::NotLeader(NotLeader { leader_hint })) }
}

pub(crate) fn locked(key: Vec<u8>, lock: Lock) -> KeyError {
    KeyError {
        kind: Some(Kind::Locked(kv::Locked {
            primary: lock.primary,
            lock_ts: lock.start_ts,
            ttl: lock.ttl,
            detail: String::new(),
            key,
        })),
    }
}

/// Build an `Undetermined` key-error: the write was appended, but its commit was never confirmed.
/// It must not be `NotLeader`: clients retry that, and a write that did commit could apply twice.
pub(crate) fn undetermined() -> KeyError {
    KeyError {
        kind: Some(Kind::Undetermined(
            "write appended but not confirmed committed — it may or may not have applied; read \
             the key back to find out"
                .to_string(),
        )),
    }
}

/// AP regions have no two-phase commit, so transactions are refused there.
pub(crate) fn ap_no_txn() -> Status {
    Status::failed_precondition(
        "AP regions are leaderless (LWW); use autocommit Put/Delete, not transactions",
    )
}

/// Map an engine error to the wire. Conflicts and live locks are expected outcomes, returned as a
/// `KeyError` in the response. Everything else fails the RPC.
pub(crate) fn classify(e: Error) -> Result<KeyError, Status> {
    match e {
        Error::Conflict(detail) => {
            Ok(KeyError { kind: Some(Kind::Conflict(kv::Conflict { detail })) })
        }
        Error::KeyIsLocked(detail) => Ok(KeyError { kind: Some(Kind::Retryable(detail)) }),
        Error::InvalidArgument(d) => Err(Status::invalid_argument(d)),
        Error::Io(e) => Err(Status::internal(format!("io: {e}"))),
        Error::Corruption(d) => Err(Status::internal(format!("corruption: {d}"))),
    }
}

/// Convert a failed PD call for the client: keep PD's own status code and message, or say that PD
/// is unreachable.
pub(crate) fn pd_status(s: Status) -> Status {
    // Only a transport failure has a source error; a status returned by PD has none.
    if std::error::Error::source(&s).is_some() {
        return Status::unavailable(
            "PD is unreachable — tables can only be created while PD is up",
        );
    }
    Status::new(s.code(), s.message().to_string())
}

pub(crate) fn committed_status(commit_ts: u64) -> kv::CheckTxnStatusResponse {
    kv::CheckTxnStatusResponse { fate: kv::TxnFate::Committed as i32, commit_ts, ttl: 0, error: None }
}

pub(crate) fn rolled_back_status() -> kv::CheckTxnStatusResponse {
    kv::CheckTxnStatusResponse { fate: kv::TxnFate::RolledBack as i32, commit_ts: 0, ttl: 0, error: None }
}

pub(crate) fn locked_status(ttl: u64) -> kv::CheckTxnStatusResponse {
    kv::CheckTxnStatusResponse { fate: kv::TxnFate::Locked as i32, commit_ts: 0, ttl, error: None }
}

/// A failed status check. Callers must look at `error` first; `fate` means nothing here.
pub(crate) fn check_status_err(ke: KeyError) -> kv::CheckTxnStatusResponse {
    kv::CheckTxnStatusResponse {
        fate: kv::TxnFate::RolledBack as i32,
        commit_ts: 0,
        ttl: 0,
        error: Some(ke),
    }
}

pub(crate) fn to_engine_mutation(m: &kv::Mutation) -> Mutation {
    match kv::Op::try_from(m.op) {
        Ok(kv::Op::Delete) => Mutation::delete(m.key.clone()),
        _ => Mutation::put(m.key.clone(), m.value.clone()),
    }
}

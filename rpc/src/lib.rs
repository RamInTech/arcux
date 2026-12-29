//! The arcux wire contract: generated gRPC types for the kv, raft and pd services, shared by server
//! and client. Field numbers are append-only, and removed fields are `reserved`.

/// Wire-contract version. Bump it for each schema change, which must be append-only so older peers
/// stay compatible.
/// - v1: initial kv, raft and pd services.
/// - v2: `kv.Context` routing, `kv.SplitRegion`, `pd.ListRegions` and regions on heartbeats added.
/// - v3: node ids and addresses on PD messages; `HeartbeatResponse` carries assigned regions.
/// - v4: `group_id` on Raft requests, so one service carries many region groups.
/// - v5: `kv.ReplicateAp` added for leaderless AP writes.
/// - v6: `LogEntry.entry_type` and `conf_state` on InstallSnapshot, for membership changes.
/// - v7: `kv.CheckTxnStatus` and `kv.ResolveLock` added for cross-region transactions.
/// - v8: InstallSnapshot carries `learners`; `raft.TimeoutNow` added for leadership transfer.
/// - v9: `kv.ApDigest` and `kv.ApFetch` added for AP anti-entropy.
/// - v10: `table` on Get, Put and Delete, replacing a name prefix in `key`.
/// - v11: `table` on Scan; empty bounds scan the whole table.
/// - v12: `kv.CreateTable` and `kv.Regime` added.
/// - v13: `kv.ListTables` and `kv.TableInfo` added.
/// - v14: `pd.ListTables` and `pd.TableDecl` added; `regime` and `voters` on `pd.Region`.
/// - v15: `pd.CreateTable`, `kv.Reconcile` and a versioned catalog on `HeartbeatResponse` added.
/// - v16: numeric table ids, which prefix every key; peer addresses in `HeartbeatResponse.nodes`.
/// - v17: `pd.Region.desired`, the voter set PD wants a region to grow to.
/// - v18: `HeartbeatResponse.replicas`, the voter target per region; 0 means unknown.
/// - v19: `HeartbeatRequest.store_id`, so two data directories cannot share a node id.
/// - v20: `read_round` on AppendEntries, to confirm leadership before a read.
/// - v21: `KeyError.undetermined`, for a write that may or may not commit; do not retry it.
/// - v22: `ScanResponse.error` and `Locked.key`, so a scan reports a lock instead of hiding the row.
/// - v23: `RequestVote.pre_vote` and `pd.Region.voters_index`, to replace a dead voter safely.
/// - v24: `kv.SplitRegion`, `kv.MergeRegion` and `pd.ListRegions` removed; nothing called them.
pub const VERSION: u32 = 24;

/// The transactional + autocommit KV surface, plus the internal node-to-node RPCs.
pub mod kv {
    tonic::include_proto!("kv");
}

/// Raft RPCs, spoken between data nodes and between PD replicas.
pub mod raft {
    tonic::include_proto!("raft");
}

/// Placement Driver RPCs: timestamps, heartbeats, routing and the table catalog.
pub mod pd {
    tonic::include_proto!("pd");
}

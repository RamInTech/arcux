//! The gRPC handlers: `KvService` for clients and AP peers, `RaftService` for Raft peers.

use std::pin::Pin;
use std::sync::Arc;

use arcux_engine::{Error, Value};
use arcux_rpc::kv::kv_service_server::KvService;
use arcux_rpc::kv::{self, Context, KeyError};
use arcux_rpc::pd;
use arcux_rpc::raft;
use arcux_rpc::raft::raft_service_server::RaftService;
use tonic::{Request, Response, Status};

use crate::multiraft::Regime;
use crate::raft_group::{RaftGroup, ReadResult};
use crate::request_log::log_kv;
use crate::wire::*;
use crate::{anti_entropy, catalog, regime_name, run_blocking, AppState};

#[derive(Clone)]
pub struct KvApi {
    pub(crate) state: Arc<AppState>,
}

impl KvApi {
    /// PD replies once a quorum hosts the region, so the table is usable when this returns.
    async fn create_table_via_pd(
        &self,
        name: String,
        regime: Regime,
    ) -> Result<Response<kv::CreateTableResponse>, Status> {
        let Some(pd) = self.state.pd.get() else {
            return Err(Status::internal("create_table: PD handle vanished"));
        };
        let req = pd::CreateTableRequest {
            name: name.clone(),
            regime: match regime {
                Regime::Ap => pd::Regime::Ap as i32,
                Regime::Cp => pd::Regime::Cp as i32,
            },
        };
        let resp = pd
            .link
            .call(|mut c| {
                let req = req.clone();
                async move { c.create_table(req).await }
            })
            .await
            .map_err(pd_status)?;

        let region = resp
            .region
            .ok_or_else(|| Status::internal("create_table: PD returned no region"))?;

        // The caller may write to the table next, so adopt it now. Record the regime PD reports: it
        // differs from the requested one if the table already existed.
        let _ = self.state.reconcile().await;
        let actual = arcux_pd::convert::regime_from_proto(region.regime).into();
        self.state.tables.insert(catalog::Table { id: resp.table_id, name, regime: actual });
        Ok(Response::new(kv::CreateTableResponse {
            region: Some(kv::RegionInfo {
                id: region.id,
                start_key: region.start_key,
                end_key: region.end_key,
                epoch: region.epoch,
            }),
            table_id: resp.table_id,
        }))
    }
}

#[tonic::async_trait]
impl KvService for KvApi {
    async fn begin(
        &self,
        _request: Request<kv::BeginRequest>,
    ) -> Result<Response<kv::BeginResponse>, Status> {
        let state = self.state.clone();
        let start_ts = run_blocking(move || state.clock().now()).await??;
        Ok(Response::new(kv::BeginResponse { start_ts }))
    }

    async fn prewrite(
        &self,
        request: Request<kv::PrewriteRequest>,
    ) -> Result<Response<kv::PrewriteResponse>, Status> {
        let req = request.into_inner();
        if req.mutations.iter().any(|m| self.state.ap_for(&m.key).is_some()) {
            return Err(ap_no_txn());
        }
        // Route by the mutations' region, not the primary's, which may be elsewhere.
        let error = match self.state.group_for_all(req.mutations.iter().map(|m| &m.key)) {
            Ok(g) => self.state.replicated_prewrite(&g, req).await?,
            Err(ke) => Some(ke),
        };
        Ok(Response::new(kv::PrewriteResponse { errors: error.into_iter().collect() }))
    }

    async fn commit(
        &self,
        request: Request<kv::CommitRequest>,
    ) -> Result<Response<kv::CommitResponse>, Status> {
        let req = request.into_inner();
        if self.state.ap_for(&req.primary).is_some() {
            return Err(ap_no_txn());
        }
        let (commit_ts, error) =
            match self.state.group_for_all(std::iter::once(&req.primary).chain(&req.keys)) {
                Ok(g) => self.state.replicated_commit(&g, req).await?,
                Err(ke) => (0, Some(ke)),
            };
        Ok(Response::new(kv::CommitResponse { commit_ts, error }))
    }

    async fn get(
        &self,
        request: Request<kv::GetRequest>,
    ) -> Result<Response<kv::GetResponse>, Status> {
        let mut req = request.into_inner();
        req.key = self.state.stored_key(&req.table, &req.key)?;
        let reply = |result: Result<Option<Vec<u8>>, KeyError>, read_ts| {
            let (value, error) = match result {
                Ok(value) => (value, None),
                Err(ke) => (None, Some(ke)),
            };
            let found = value.is_some();
            Ok(Response::new(kv::GetResponse { found, value: value.unwrap_or_default(), error, read_ts }))
        };
        if let Some(ke) = self.state.check_context(&req.context, &req.key) {
            return reply(Err(ke), 0);
        }
        if let Some(region_id) = self.state.ap_for(&req.key) {
            log_kv(&self.state.tables.snapshot(), region_id, self.state.node_id, "GET (AP, read-repair)", &req.key, 0);
            return match self.state.ap_read_repair(region_id, &req.key).await? {
                Ok(value) => reply(Ok(value), 0),
                Err(e) => reply(Err(classify(e)?), 0),
            };
        }
        // A leader cut off from the cluster still believes it leads and would return stale values,
        // so a majority must confirm it first.
        let Some(group) = self.state.group_for(&req.key) else {
            return reply(Err(region_stale(0)), 0);
        };
        if let ReadResult::NotLeader { leader_hint } = group.read_index().await {
            return reply(Err(not_leader(leader_hint)), 0);
        }
        log_kv(
            &self.state.tables.snapshot(),
            self.state.regions.route(&req.key).map(|r| r.id).unwrap_or(0),
            self.state.node_id,
            "GET (leader)",
            &req.key,
            0,
        );
        // Take the timestamp first: it decides which in-flight writes this read must wait for.
        let read_ts = if req.read_ts == 0 {
            let clock = self.state.clock();
            run_blocking(move || clock.now()).await??
        } else {
            req.read_ts
        };
        // `[key, key ++ 0x00)` covers this key alone.
        let mut after = req.key.clone();
        after.push(0);
        self.state.await_in_flight(&req.key, &after, read_ts).await?;
        // Resolving a lock must go through Raft, so a read only reports it.
        let (engine, key) = (self.state.engine.clone(), req.key.clone());
        match run_blocking(move || engine.mvcc_get_unresolved(&key, read_ts)).await? {
            Ok(value) => reply(Ok(value), read_ts),
            Err(e) => {
                if matches!(e, Error::KeyIsLocked(_)) {
                    if let Some(locked) = self.state.locked_key_error(&req.key).await? {
                        return reply(Err(locked), read_ts);
                    }
                }
                reply(Err(classify(e)?), read_ts)
            }
        }
    }

    async fn put(
        &self,
        request: Request<kv::PutRequest>,
    ) -> Result<Response<kv::PutResponse>, Status> {
        let req = request.into_inner();
        let (commit_ts, error) =
            self.write(&req.table, &req.key, Value::Put(req.value), &req.context).await?;
        Ok(Response::new(kv::PutResponse { commit_ts, error }))
    }

    async fn delete(
        &self,
        request: Request<kv::DeleteRequest>,
    ) -> Result<Response<kv::DeleteResponse>, Status> {
        let req = request.into_inner();
        let (commit_ts, error) =
            self.write(&req.table, &req.key, Value::Delete, &req.context).await?;
        Ok(Response::new(kv::DeleteResponse { commit_ts, error }))
    }

    async fn scan(
        &self,
        request: Request<kv::ScanRequest>,
    ) -> Result<Response<kv::ScanResponse>, Status> {
        let mut req = request.into_inner();

        let whole_table = req.start_key.is_empty() && req.end_key.is_empty();
        let id = self.state.table_id(&req.table)?;
        let (table_start, table_end) = catalog::table_range(id);
        if whole_table {
            req.start_key = table_start;
            req.end_key = table_end;
        } else {
            req.start_key = catalog::table_key(id, &req.start_key);
            // An empty end means the end of this table, not of the keyspace.
            req.end_key = if req.end_key.is_empty() {
                table_end
            } else {
                catalog::table_key(id, &req.end_key)
            };
        }

        if self.state.check_context(&req.context, &req.start_key).is_some() {
            return Err(Status::failed_precondition("region stale; re-resolve and rescan"));
        }
        // As in `get`: AP reads the newest versions, and CP needs a confirmed leader.
        let newest = self.state.ap_for(&req.start_key).is_some();
        if !newest {
            let Some(group) = self.state.group_for(&req.start_key) else {
                return Err(Status::failed_precondition("region not hosted on this node"));
            };
            if let ReadResult::NotLeader { .. } = group.read_index().await {
                return Err(Status::unavailable("not the region leader; scan on the leader"));
            }
        }

        let state = self.state.clone();
        let read_ts = if newest {
            u64::MAX
        } else if req.read_ts == 0 {
            let clock = self.state.clock();
            run_blocking(move || clock.now()).await??
        } else {
            req.read_ts
        };
        // Without this wait, the scan would silently skip a row still in flight.
        self.state.await_in_flight(&req.start_key, &req.end_key, read_ts).await?;
        let scanned = run_blocking(move || loop {
            match state.engine.scan(&req.start_key, &req.end_key, read_ts, req.limit as usize, false) {
                Err(Error::KeyIsLocked(_)) => {
                    // Report which lock, so the client can resolve it. If it is gone, scan again.
                    if let Some(l) = state.engine.first_lock(&req.start_key, &req.end_key, read_ts)? {
                        return Ok(Err(l));
                    }
                }
                done => return done.map(Ok),
            }
        })
        .await?
        .map_err(|e: Error| Status::internal(format!("scan: {e}")))?;
        let pairs = match scanned {
            Ok(pairs) => pairs,
            Err((key, lock)) => {
                let error = Some(locked(key, lock));
                return Ok(Response::new(kv::ScanResponse { pairs: vec![], error }));
            }
        };

        let pairs = pairs
            .into_iter()
            .map(|(key, value)| kv::Kv { key: catalog::strip_table_prefix(&key).to_vec(), value })
            .collect();
        Ok(Response::new(kv::ScanResponse { pairs, error: None }))
    }

    /// PD allocates the id and region. There is no local fallback: nodes choosing ids themselves
    /// could give one name two key ranges.
    async fn create_table(
        &self,
        request: Request<kv::CreateTableRequest>,
    ) -> Result<Response<kv::CreateTableResponse>, Status> {
        let req = request.into_inner();
        if req.name.is_empty() || req.name == catalog::DEFAULT_TABLE_NAME {
            return Err(Status::invalid_argument(format!(
                "create_table: {:?} is reserved — it is the table an omitted table name resolves to",
                catalog::DEFAULT_TABLE_NAME
            )));
        }
        let regime = match kv::Regime::try_from(req.regime) {
            Ok(kv::Regime::Cp) => Regime::Cp,
            Ok(kv::Regime::Ap) => Regime::Ap,
            Err(_) => return Err(Status::invalid_argument("create_table: invalid regime")),
        };
        if self.state.pd.get().is_none() {
            return Err(Status::failed_precondition(
                "create_table: PD allocates table ids, and this node has none — start it with --pd",
            ));
        }
        // A quick local check; PD makes the authoritative one. A re-create with the same regime
        // still goes to PD, so a client can safely retry.
        if let Some(existing) = self.state.tables.snapshot().regime_of(&req.name) {
            if existing != regime {
                return Err(Status::already_exists(format!(
                    "table {:?} already exists as {}",
                    req.name,
                    regime_name(existing)
                )));
            }
        }
        self.create_table_via_pd(req.name, regime).await
    }

    /// A table created through another node appears once PD's assignment arrives here.
    async fn list_tables(
        &self,
        _request: Request<kv::ListTablesRequest>,
    ) -> Result<Response<kv::ListTablesResponse>, Status> {
        let mut tables: Vec<kv::TableInfo> = self
            .state
            .declared_tables()
            .iter()
            .map(|t| kv::TableInfo {
                name: t.name.clone(),
                regime: match t.regime {
                    Regime::Cp => kv::Regime::Cp as i32,
                    Regime::Ap => kv::Regime::Ap as i32,
                },
                id: t.id,
            })
            .collect();
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Response::new(kv::ListTablesResponse { tables }))
    }

    /// The reply lists the hosted regions, so PD can tell when a quorum of a new region is ready.
    async fn reconcile(
        &self,
        _request: Request<kv::ReconcileRequest>,
    ) -> Result<Response<kv::ReconcileResponse>, Status> {
        let version = self
            .state
            .reconcile()
            .await
            .map_err(|e| Status::internal(format!("reconcile: {e}")))?;
        Ok(Response::new(kv::ReconcileResponse {
            catalog_version: version,
            region_ids: self.state.regions.list().iter().map(|r| r.id).collect(),
        }))
    }

    async fn replicate_ap(
        &self,
        request: Request<kv::ReplicateApRequest>,
    ) -> Result<Response<kv::ReplicateApResponse>, Status> {
        let req = request.into_inner();
        let value = if req.is_delete { Value::Delete } else { Value::Put(req.value) };
        self.state.ap_apply(req.key, value, req.hlc_ts).await?;
        Ok(Response::new(kv::ReplicateApResponse {}))
    }

    async fn ap_digest(
        &self,
        request: Request<kv::ApDigestRequest>,
    ) -> Result<Response<kv::ApDigestResponse>, Status> {
        let region_id = request.into_inner().region_id;
        let Some(region) = self.state.regions.by_id(region_id) else {
            return Ok(Response::new(kv::ApDigestResponse { leaves: vec![] }));
        };
        let digest = self.state.ap_digest(&region).await?;
        Ok(Response::new(kv::ApDigestResponse { leaves: digest.leaves }))
    }

    async fn ap_fetch(
        &self,
        request: Request<kv::ApFetchRequest>,
    ) -> Result<Response<kv::ApFetchResponse>, Status> {
        let req = request.into_inner();
        let Some(region) = self.state.regions.by_id(req.region_id) else {
            return Ok(Response::new(kv::ApFetchResponse { entries: vec![] }));
        };
        let engine = self.state.engine.clone();
        let (start, end) = (region.start, region.end);
        let want_buckets: std::collections::HashSet<usize> =
            req.buckets.iter().map(|b| *b as usize).collect();
        let want_keys = req.keys;
        let entries = run_blocking(move || -> Result<Vec<kv::ApEntry>, Error> {
            let mut out = Vec::new();
            for k in &want_keys {
                let mut succ = k.clone();
                succ.push(0);
                if let Some((key, ts, value, is_delete)) =
                    engine.scan_versions(k, &succ, 1)?.into_iter().next()
                {
                    out.push(kv::ApEntry { key, hlc: ts, value, is_delete });
                }
            }
            if !want_buckets.is_empty() {
                for (key, ts, value, is_delete) in engine.scan_versions(&start, &end, 0)? {
                    if want_buckets.contains(&anti_entropy::bucket_of(&key)) {
                        out.push(kv::ApEntry { key, hlc: ts, value, is_delete });
                    }
                }
            }
            Ok(out)
        })
        .await?
        .map_err(|e| Status::internal(format!("ap fetch scan: {e}")))?;
        Ok(Response::new(kv::ApFetchResponse { entries }))
    }

    async fn check_txn_status(
        &self,
        request: Request<kv::CheckTxnStatusRequest>,
    ) -> Result<Response<kv::CheckTxnStatusResponse>, Status> {
        let req = request.into_inner();
        let Some(g) = self.state.group_for(&req.primary) else {
            return Ok(Response::new(check_status_err(region_stale(0))));
        };
        let resp = self.state.check_txn_status(&g, req.primary, req.start_ts, req.now_ts).await?;
        Ok(Response::new(resp))
    }

    async fn resolve_lock(
        &self,
        request: Request<kv::ResolveLockRequest>,
    ) -> Result<Response<kv::ResolveLockResponse>, Status> {
        let req = request.into_inner();
        let error = match self.state.group_for_all(req.keys.iter()) {
            Ok(g) => self.state.replicated_resolve(&g, req.keys, req.start_ts, req.commit_ts).await?,
            Err(ke) => Some(ke),
        };
        Ok(Response::new(kv::ResolveLockResponse { error }))
    }
}

impl KvApi {
    /// Returns `(commit_ts, error)`, with `commit_ts` 0 on error.
    async fn write(
        &self,
        table: &str,
        key: &[u8],
        value: Value,
        context: &Option<Context>,
    ) -> Result<(u64, Option<KeyError>), Status> {
        let key = self.state.stored_key(table, key)?;
        if let Some(ke) = self.state.check_context(context, &key) {
            return Ok((0, Some(ke)));
        }
        if let Some(region_id) = self.state.ap_for(&key) {
            return Ok((self.state.ap_write(region_id, key, value).await?, None));
        }
        match self.state.group_for(&key) {
            Some(g) => self.state.replicated_autocommit(&g, key, value).await,
            None => Ok((0, Some(region_stale(0)))),
        }
    }
}

#[derive(Clone)]
pub struct RaftApi {
    pub(crate) state: Arc<AppState>,
}

impl RaftApi {
    fn group(&self, group_id: u64) -> Result<RaftGroup, Status> {
        self.state
            .raft_group(group_id)
            .ok_or_else(|| Status::not_found(format!("no Raft group {group_id} on this node")))
    }
}

#[tonic::async_trait]
impl RaftService for RaftApi {
    type AppendEntriesStream = Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<
                    Item = Result<raft::AppendEntriesResponse, Status>,
                > + Send
                + 'static,
        >,
    >;

    async fn request_vote(
        &self,
        request: Request<raft::RequestVoteRequest>,
    ) -> Result<Response<raft::RequestVoteResponse>, Status> {
        let req = request.into_inner();
        let group = self.group(req.group_id)?;
        Ok(Response::new(group.handle_request_vote(req).await))
    }

    async fn append_entries(
        &self,
        request: Request<raft::AppendEntriesRequest>,
    ) -> Result<Response<Self::AppendEntriesStream>, Status> {
        let req = request.into_inner();
        // The RPC is server-streaming, but one append yields one response.
        let resp = self.group(req.group_id)?.handle_append_entries(req).await;
        Ok(Response::new(Box::pin(tokio_stream::once(Ok(resp)))))
    }

    async fn install_snapshot(
        &self,
        request: Request<raft::InstallSnapshotRequest>,
    ) -> Result<Response<raft::InstallSnapshotResponse>, Status> {
        let req = request.into_inner();
        let group = self.group(req.group_id)?;
        Ok(Response::new(group.handle_install_snapshot(req).await))
    }

    async fn timeout_now(
        &self,
        request: Request<raft::TimeoutNowRequest>,
    ) -> Result<Response<raft::TimeoutNowResponse>, Status> {
        let req = request.into_inner();
        self.group(req.group_id)?.handle_timeout_now(req).await;
        Ok(Response::new(raft::TimeoutNowResponse {}))
    }
}

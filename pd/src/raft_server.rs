//! Serves a replicated PD node: `PdService` for clients and `RaftService` for its peers.
//!
//! Only the leader answers PD requests, because two sources of timestamps would break snapshot
//! isolation. A follower returns `UNAVAILABLE` with the leader's address.

use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use arcux_rpc::kv::kv_service_client::KvServiceClient;
use arcux_rpc::pd::pd_service_server::{PdService, PdServiceServer};
use arcux_rpc::pd::{
    CreateTableRequest, CreateTableResponse, GetRegionRequest, GetRegionResponse,
    GetTimestampRequest, GetTimestampResponse, HeartbeatRequest, HeartbeatResponse,
    ListTablesRequest, ListTablesResponse,
};
use arcux_rpc::raft::raft_service_server::{RaftService, RaftServiceServer};
use arcux_rpc::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    RequestVoteRequest, RequestVoteResponse, TimeoutNowRequest, TimeoutNowResponse,
};

use crate::cluster::{now_ms, SilenceWatch};
use crate::convert::{
    list_tables_response, node_addr_to_proto, regime_from_proto, replica_set_from_proto,
    replica_set_to_proto, table_to_proto,
};
use crate::raft_group::{self, PdGroup, PdGroupOptions};

#[derive(Clone, Copy, Debug)]
pub struct FailureDetector {
    pub down_after: Duration,
    /// Long enough for a restart: replacing a node copies all its data.
    pub lost_after: Duration,
    pub interval: Duration,
}

impl Default for FailureDetector {
    fn default() -> Self {
        FailureDetector {
            down_after: Duration::from_secs(6),
            lost_after: Duration::from_secs(5 * 60),
            interval: Duration::from_secs(1),
        }
    }
}

fn identity_conflict(node_id: u64, bound: &str) -> Status {
    Status::already_exists(format!(
        "node id {node_id} already belongs to another data directory (store {bound}) — a second \
         process started with -n {node_id}, or a disk reused under it. Every node needs its own -n, \
         and a replacement disk needs a new one"
    ))
}

fn regime_name(regime: crate::Regime) -> &'static str {
    match regime {
        crate::Regime::Cp => "CP",
        crate::Regime::Ap => "AP",
    }
}

#[derive(Clone)]
pub struct ReplicatedPdApi {
    group: PdGroup,
}

impl ReplicatedPdApi {
    pub fn new(group: PdGroup) -> ReplicatedPdApi {
        ReplicatedPdApi { group }
    }

    fn redirect(&self) -> Status {
        match self.group.leader_addr() {
            Some(addr) => Status::unavailable(format!("not pd leader; leader at {addr}")),
            None => Status::unavailable("not pd leader; no leader elected yet"),
        }
    }
}

#[tonic::async_trait]
impl PdService for ReplicatedPdApi {
    async fn get_timestamp(
        &self,
        request: Request<GetTimestampRequest>,
    ) -> Result<Response<GetTimestampResponse>, Status> {
        let count = request.into_inner().count.max(1);
        match self.group.alloc_ts(count as u64).await {
            Some((first, n)) => {
                Ok(Response::new(GetTimestampResponse { timestamp: first, count: n as u32 }))
            }
            None => Err(self.redirect()),
        }
    }

    async fn get_region(
        &self,
        request: Request<GetRegionRequest>,
    ) -> Result<Response<GetRegionResponse>, Status> {
        if !self.group.is_leader() {
            return Err(self.redirect());
        }
        let key = request.into_inner().key;
        match self.group.fsm().route(&key) {
            Some(p) => Ok(Response::new(GetRegionResponse {
                region_id: p.region.id,
                start_key: p.region.start,
                end_key: p.region.end,
                epoch: p.region.epoch,
                node_id: p.node_id,
                address: p.address,
            })),
            None => Err(Status::not_found("no live region covers the key")),
        }
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let req = request.into_inner();
        // Refuse an impostor before proposing: its address would send peers' Raft traffic to a disk
        // without that log.
        if let Some(bound) = self.group.fsm().store_conflict(req.node_id, &req.store_id) {
            return Err(identity_conflict(req.node_id, &bound));
        }
        let reported = req.regions.iter().map(replica_set_from_proto).collect();
        match self.group.heartbeat(req.node_id, req.address, reported, now_ms(), req.store_id.clone()).await {
            // Two first heartbeats for one id can both pass the check above. `apply` binds one; the
            // loser learns of it here.
            Some(_) if self.group.fsm().store_conflict(req.node_id, &req.store_id).is_some() => {
                let bound = self.group.fsm().store_conflict(req.node_id, &req.store_id).unwrap_or_default();
                Err(identity_conflict(req.node_id, &bound))
            }
            Some((assigned, catalog_version)) => {
                let fsm = self.group.fsm();
                Ok(Response::new(HeartbeatResponse {
                    regions: assigned.iter().map(replica_set_to_proto).collect(),
                    catalog_version,
                    tables: fsm.catalog().iter().map(table_to_proto).collect(),
                    nodes: fsm
                        .node_addrs()
                        .iter()
                        .map(|(id, addr)| node_addr_to_proto(*id, addr))
                        .collect(),
                    // `desired` alone cannot show whether a one-voter region is complete or the
                    // first of three.
                    replicas: fsm.replicas() as u32,
                }))
            }
            None => Err(self.redirect()),
        }
    }

    async fn list_tables(
        &self,
        _request: Request<ListTablesRequest>,
    ) -> Result<Response<ListTablesResponse>, Status> {
        if !self.group.is_leader() {
            return Err(self.redirect());
        }
        Ok(Response::new(list_tables_response(self.group.fsm().catalog())))
    }

    /// For a CP table, success means a majority of its voters host the region. `Unavailable` after
    /// the declaration means it exists but is not ready yet.
    async fn create_table(
        &self,
        request: Request<CreateTableRequest>,
    ) -> Result<Response<CreateTableResponse>, Status> {
        if !self.group.is_leader() {
            return Err(self.redirect());
        }
        let req = request.into_inner();
        if req.name.is_empty() || req.name == crate::DEFAULT_TABLE_NAME {
            // `apply` would ignore this, and the caller would see a misleading leadership error.
            return Err(Status::invalid_argument(format!(
                "create_table: {:?} is reserved — it is the table an omitted table name resolves to",
                crate::DEFAULT_TABLE_NAME
            )));
        }
        let regime = regime_from_proto(req.regime);

        let Some((table_id, carved, version)) = self.group.declare_table(req.name.clone(), regime).await
        else {
            return Err(self.redirect());
        };
        // A retry after a lost reply succeeds, unless the regimes differ.
        if carved.regime != regime {
            return Err(Status::already_exists(format!(
                "table {:?} already exists as {}",
                req.name,
                regime_name(carved.regime)
            )));
        }

        let confirmed = self.push_reconcile(version).await;
        if regime == crate::Regime::Cp && !carved.voters.is_empty() {
            let needed = carved.voters.len() / 2 + 1;
            let ready = carved.voters.iter().filter(|v| confirmed.contains(v)).count();
            if ready < needed {
                return Err(Status::unavailable(format!(
                    "create_table: only {ready} of {} voters hosted {:?} within the push, and a CP \
                     region needs {needed}. It is declared and will converge on the next \
                     heartbeat — retry the write shortly",
                    carved.voters.len(),
                    req.name
                )));
            }
        }

        Ok(Response::new(CreateTableResponse {
            region: Some(replica_set_to_proto(&carved)),
            catalog_version: version,
            table_id,
        }))
    }
}

impl ReplicatedPdApi {
    /// Ask every live node to re-read its assignment now, even one with no region: a client may ask
    /// it about the new table. Returns the ids that applied at least `version`.
    async fn push_reconcile(&self, version: u64) -> Vec<u64> {
        let live = self.group.fsm().members().nodes_in(crate::Health::Live);
        let nodes = self.group.fsm().node_addrs().into_iter().filter(|(id, _)| live.contains(id));

        let mut tasks = Vec::new();
        for (id, addr) in nodes {
            tasks.push(tokio::spawn(async move {
                let mut client = KvServiceClient::connect(addr).await.ok()?;
                let resp =
                    client.reconcile(arcux_rpc::kv::ReconcileRequest {}).await.ok()?.into_inner();
                (resp.catalog_version >= version).then_some(id)
            }));
        }
        let mut confirmed = Vec::new();
        for t in tasks {
            if let Ok(Some(id)) = t.await {
                confirmed.push(id);
            }
        }
        confirmed
    }
}

#[derive(Clone)]
pub struct PdRaftApi {
    group: PdGroup,
}

impl PdRaftApi {
    pub fn new(group: PdGroup) -> PdRaftApi {
        PdRaftApi { group }
    }
}

#[tonic::async_trait]
impl RaftService for PdRaftApi {
    type AppendEntriesStream = Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<Item = Result<AppendEntriesResponse, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn request_vote(
        &self,
        request: Request<RequestVoteRequest>,
    ) -> Result<Response<RequestVoteResponse>, Status> {
        Ok(Response::new(self.group.handle_request_vote(request.into_inner()).await))
    }

    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<Self::AppendEntriesStream>, Status> {
        let resp = self.group.handle_append_entries(request.into_inner()).await;
        Ok(Response::new(Box::pin(tokio_stream::once(Ok(resp)))))
    }

    async fn install_snapshot(
        &self,
        request: Request<InstallSnapshotRequest>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        Ok(Response::new(self.group.handle_install_snapshot(request.into_inner()).await))
    }

    async fn timeout_now(
        &self,
        request: Request<TimeoutNowRequest>,
    ) -> Result<Response<TimeoutNowResponse>, Status> {
        self.group.handle_timeout_now(request.into_inner()).await;
        Ok(Response::new(TimeoutNowResponse {}))
    }
}

pub async fn serve_on<F>(
    group: PdGroup,
    listener: TcpListener,
    detector: FailureDetector,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: Future<Output = ()> + Send + 'static,
{
    // Its verdicts go through Raft, so every replica agrees on them.
    let detecting = group.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(detector.interval);
        let mut watch = SilenceWatch::default();
        loop {
            tick.tick().await;
            if !detecting.is_leader() {
                watch = SilenceWatch::default(); // heartbeats now go to another leader
                continue;
            }
            let heard = detecting.fsm().members().heard();
            for verdict in watch.overdue(&heard, Instant::now(), detector.down_after, detector.lost_after) {
                detecting.mark(verdict);
            }
        }
    });

    Server::builder()
        .add_service(PdServiceServer::new(ReplicatedPdApi::new(group.clone())))
        .add_service(RaftServiceServer::new(PdRaftApi::new(group)).max_decoding_message_size(usize::MAX))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}

/// The log must be durable, or a new leader could reissue timestamps.
pub fn start_group(
    node_id: u64,
    addrs: std::collections::HashMap<u64, String>,
    data_dir: impl AsRef<std::path::Path>,
) -> std::io::Result<PdGroup> {
    let mut voters: Vec<u64> = addrs.keys().copied().collect();
    voters.sort_unstable();
    let storage = arcux_raft_wal::WalStorage::open(data_dir.as_ref().join("raft"))?;
    Ok(raft_group::start(PdGroupOptions { id: node_id, voters, addrs, storage }))
}

/// `addrs` maps every voter id, including this node's, to its address. `replicas` is the voter
/// count each data region is kept at.
pub async fn serve(
    node_id: u64,
    addrs: std::collections::HashMap<u64, String>,
    listen: std::net::SocketAddr,
    data_dir: impl AsRef<std::path::Path>,
    replicas: usize,
    detector: FailureDetector,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let data_dir = data_dir.as_ref();
    let group = start_group(node_id, addrs, data_dir)?;
    group.fsm().set_replicas(replicas);
    let listener = crate::bind(listen, "arcux-pd").await?;
    eprintln!(
        "arcux-pd (replicated) node {node_id} listening on {} (data {}, {replicas} replicas per region)",
        listener.local_addr()?,
        data_dir.display()
    );
    let shutdown = async move {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("arcux-pd node {node_id} shutting down");
    };
    serve_on(group, listener, detector, shutdown).await?;
    Ok(())
}

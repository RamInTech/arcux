//! The data-node gRPC server over the storage engine. Blocking engine work runs through
//! `spawn_blocking`, so an fsync never stalls the tokio reactor.
//!
//! A request whose routing [`Context`] is out of date gets a `RegionStale` key-error.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use arcux_engine::{Engine, Options};
use arcux_pd::{Region, RegionRegistry};
use arcux_rpc::kv::kv_service_server::KvServiceServer;
use arcux_rpc::kv::{Context, KeyError};
use arcux_rpc::raft::raft_service_server::RaftServiceServer;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::Status;

pub mod anti_entropy;
pub mod ap;
mod apply;
pub mod catalog;
mod clock;
mod cp;
pub mod hlc;
pub mod memlock;
pub mod multiraft;
pub mod pd_link;
mod placement;
pub mod raft_cmd;
pub mod raft_group;
mod request_log;
mod service;
pub mod upreplicate;
mod wire;

pub use clock::{LocalClock, TimestampSource, TsoUnavailable};
pub use request_log::log_requests;

use ap::ApReplication;
use hlc::Hlc;
use multiraft::{MultiRaft, Regime, RegionPlacement};
use raft_group::RaftGroup;
use service::{KvApi, RaftApi};
use wire::region_stale;

struct PdHandle {
    link: Arc<pd_link::PdLink>,
    node_id: u64,
    address: String,
}

const DEFAULT_HEARTBEAT_MS: u64 = 1_000;

/// One heartbeat per tick, election timeout about 10-20 ticks.
const DEFAULT_RAFT_TICK_MS: u64 = 30;

const DEFAULT_ANTI_ENTROPY_MS: u64 = 250;

pub struct AppState {
    pub engine: Arc<Engine>,
    node_id: u64,
    /// Heartbeats carry it, so PD can refuse a second process that claims this node id.
    store_id: String,
    /// A read whose snapshot may include one of these waits for it. See [`memlock`].
    in_flight: Arc<memlock::InFlight>,
    /// [`attach_pd`](Self::attach_pd) replaces it with PD's oracle, which all nodes must share.
    clock: RwLock<Arc<dyn TimestampSource>>,
    regions: Arc<RegionRegistry>,
    pd: OnceLock<PdHandle>,
    hb_interval_ms: AtomicU64,
    /// Tests raise it to isolate read-repair.
    ae_interval_ms: AtomicU64,
    /// `None` means the node is not replicated.
    raft: Option<MultiRaft>,
    ap: Option<ApReplication>,
    hlc: Arc<Hlc>,
    ap_digests: Mutex<HashMap<u64, (ap::DigestVersion, anti_entropy::Digest)>>,
    /// This node's copy of PD's catalog, refreshed by each new assignment.
    tables: Arc<catalog::Catalog>,
    /// Node addresses, also refreshed by each new assignment.
    peers: RwLock<HashMap<u64, String>>,
    /// Older assignments are ignored, so a delayed reply cannot restore older state.
    applied_catalog_version: AtomicU64,
    /// Held while adopting an assignment: two at once could start two Raft groups on one log.
    reconciling: tokio::sync::Mutex<()>,
    /// The voter set PD wants for each region. `drive_membership` moves the groups toward it.
    desired: RwLock<HashMap<u64, Vec<u64>>>,
}

impl AppState {
    /// A single node with a local timestamp oracle and no PD, for benchmarks and tests.
    pub fn open(opts: Options) -> arcux_engine::Result<Arc<AppState>> {
        let clock = Arc::new(LocalClock::new());
        Ok(Arc::new(AppState::assemble(opts, 1, clock, |dir| RegionRegistry::open(dir))?))
    }

    fn assemble(
        opts: Options,
        node_id: u64,
        clock: Arc<dyn TimestampSource>,
        open_regions: impl FnOnce(&Path) -> std::io::Result<RegionRegistry>,
    ) -> arcux_engine::Result<AppState> {
        // Before opening anything: using another node's Raft log would be unsafe.
        arcux_pd::format::check_or_init(&opts.data_dir, "data")?;
        let store_id = arcux_pd::format::claim_identity(&opts.data_dir, "node", node_id)?;
        let regions = open_regions(&opts.data_dir)?;
        Ok(AppState {
            engine: Arc::new(Engine::open(opts)?),
            node_id,
            store_id,
            in_flight: memlock::InFlight::new(),
            clock: RwLock::new(clock),
            regions: Arc::new(regions),
            pd: OnceLock::new(),
            hb_interval_ms: AtomicU64::new(DEFAULT_HEARTBEAT_MS),
            ae_interval_ms: AtomicU64::new(DEFAULT_ANTI_ENTROPY_MS),
            raft: None,
            ap: None,
            hlc: Arc::new(Hlc::new(node_id)),
            ap_digests: Default::default(),
            tables: catalog::Catalog::bootstrap(),
            peers: Default::default(),
            applied_catalog_version: AtomicU64::new(0),
            reconciling: Default::default(),
            desired: Default::default(),
        })
    }

    pub fn open_replicated(
        opts: Options,
        node_id: u64,
        voters: Vec<u64>,
        peers: HashMap<u64, String>,
        clock: Arc<dyn TimestampSource>,
    ) -> Result<Arc<AppState>, Box<dyn std::error::Error + Send + Sync>> {
        let placement = RegionPlacement {
            region_id: 1,
            start: Vec::new(),
            end: Vec::new(),
            epoch: 1,
            regime: Regime::Cp,
            voters,
            peers,
        };
        Self::open_multiraft(opts, node_id, vec![placement], clock)
    }

    /// Open a node that hosts the regions in `placements`. All nodes must share one timestamp
    /// oracle through `clock`, so that `commit_ts` is unique across leaders.
    pub fn open_multiraft(
        opts: Options,
        node_id: u64,
        placements: Vec<RegionPlacement>,
        clock: Arc<dyn TimestampSource>,
    ) -> Result<Arc<AppState>, Box<dyn std::error::Error + Send + Sync>> {
        let mut state =
            AppState::assemble(opts, node_id, clock, |dir| RegionRegistry::open_empty(dir, node_id))?;
        let ap = ApReplication::new();
        // Every placement is expected to share one replica set.
        if let Some(first) = placements.first() {
            state.peers = RwLock::new(first.peers.clone());
        }
        let ranges = placements.iter().map(|p| Region {
            id: p.region_id,
            start: p.start.clone(),
            end: p.end.clone(),
            epoch: p.epoch,
        });
        state.regions.adopt(ranges.collect())?;
        state.raft = Some(MultiRaft::new(HashMap::new()));
        for p in placements {
            match p.regime {
                Regime::Cp => drop(state.start_cp_group(p.region_id, p.start, p.end, p.voters, p.peers)?),
                Regime::Ap => ap.insert(p.region_id, &p.peers),
            }
        }
        state.ap = Some(ap);
        Ok(Arc::new(state))
    }

    pub fn raft_group(&self, region_id: u64) -> Option<RaftGroup> {
        self.raft.as_ref()?.group(region_id)
    }

    /// An unknown name is `failed_precondition`, because `not_found` would read as "no such key".
    fn table_id(&self, name: &str) -> Result<catalog::TableId, Status> {
        self.tables.snapshot().id_of(name).ok_or_else(|| {
            Status::failed_precondition(format!(
                "table {name:?} does not exist — create it with `create table {name} <cp|ap>`"
            ))
        })
    }

    /// `be32(table id) ++ key`.
    fn stored_key(&self, table: &str, user_key: &[u8]) -> Result<Vec<u8>, Status> {
        Ok(catalog::table_key(self.table_id(table)?, user_key))
    }

    /// For nodes built from hand-made placements without PD.
    pub fn declare_tables(&self, tables: Vec<catalog::Table>) {
        self.tables.install(tables);
    }

    pub fn hosted_region_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.regions.list().iter().map(|r| r.id).collect();
        ids.sort_unstable();
        ids
    }

    pub fn declared_tables(&self) -> Vec<catalog::Table> {
        self.tables.snapshot().list()
    }

    pub fn set_anti_entropy_interval_ms(&self, ms: u64) {
        self.ae_interval_ms.store(ms.max(1), Ordering::Relaxed);
    }

    /// Keep it shorter than PD's failure-detector timeout. Read once, by [`serve_on`].
    pub fn set_heartbeat_interval_ms(&self, ms: u64) {
        self.hb_interval_ms.store(ms.max(1), Ordering::Relaxed);
    }

    fn clock(&self) -> Arc<dyn TimestampSource> {
        self.clock.read().expect("clock poisoned").clone()
    }

    /// `None` means proceed; `Some(RegionStale)` means the client must re-route.
    fn check_context(&self, ctx: &Option<Context>, key: &[u8]) -> Option<KeyError> {
        let ctx = ctx.as_ref()?;
        if ctx.region_id == 0 {
            return None; // unrouted request
        }
        match self.regions.by_id(ctx.region_id) {
            Some(r) if r.epoch == ctx.region_epoch && r.contains(key) => None,
            Some(r) => Some(region_stale(r.epoch)),
            // 0 tells the client to re-route from scratch.
            None => Some(region_stale(0)),
        }
    }
}

fn regime_name(regime: Regime) -> &'static str {
    match regime {
        Regime::Cp => "CP",
        Regime::Ap => "AP",
    }
}

async fn run_blocking<T, F>(f: F) -> Result<T, Status>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Status::internal(format!("engine task failed: {e}")))
}

/// The background tasks and Raft groups stop with the server.
pub async fn serve_on<F>(
    state: Arc<AppState>,
    listener: TcpListener,
    shutdown: F,
) -> Result<(), tonic::transport::Error>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let hb_handle = state.pd.get().map(|_| {
        let hb = state.clone();
        tokio::spawn(async move {
            let ms = hb.hb_interval_ms.load(Ordering::Relaxed).max(1);
            let mut tick = tokio::time::interval(Duration::from_millis(ms));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if let Err(e) = hb.heartbeat().await {
                    eprintln!("heartbeat to PD failed: {e}");
                }
            }
        })
    });

    // Runs even with no AP region, because one may be created later.
    let ae_handle = state.ap.as_ref().map(|_| {
        let ae = state.clone();
        tokio::spawn(async move {
            loop {
                let ms = ae.ae_interval_ms.load(Ordering::Relaxed).max(1);
                tokio::time::sleep(Duration::from_millis(ms)).await;
                ae.reconcile_ap_once().await;
            }
        })
    });

    // A stopped node must not keep sending heartbeats, which would block re-elections.
    let shutdown_state = state.clone();

    let incoming = TcpListenerStream::new(listener);
    let result = Server::builder()
        .add_service(KvServiceServer::new(KvApi { state: state.clone() }))
        // A snapshot holds the whole region, far above tonic's 4 MiB default.
        .add_service(RaftServiceServer::new(RaftApi { state }).max_decoding_message_size(usize::MAX))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await;

    if let Some(h) = hb_handle {
        h.abort();
    }
    if let Some(h) = ae_handle {
        h.abort();
    }
    if let Some(mr) = &shutdown_state.raft {
        mr.shutdown();
    }
    result
}

/// Run a node until Ctrl-C. It starts knowing only its own identity and PD's address; startup fails
/// if PD cannot be reached.
pub async fn serve_catalog(
    opts: Options,
    addr: SocketAddr,
    node_id: u64,
    pd_endpoint: String,
    advertise: Option<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Bind first, so the advertised address has the real port.
    let listener = arcux_pd::bind(addr, "arcux-server").await?;
    let bound = listener.local_addr()?;
    let address = advertise.unwrap_or_else(|| format!("http://{bound}"));

    let state = open_pd_node(opts, node_id)?;
    state.attach_pd(pd_endpoint.clone(), address.clone()).await?;

    eprintln!("arcux-server listening on {bound} as {address} (node {node_id}, PD {pd_endpoint})");
    let tables = state
        .declared_tables()
        .iter()
        .map(|t| format!("{}={}", t.name, if t.regime == Regime::Ap { "AP" } else { "CP" }))
        .collect::<Vec<_>>()
        .join(", ");
    eprintln!("  tables: {tables}  (create more with `create table <name> <cp|ap>`)");

    serve_on(state, listener, shutdown_signal()).await?;
    Ok(())
}

/// Open a node that takes every region from PD. If each node founded its own `default` region, each
/// would accept writes the others never see. Call [`AppState::attach_pd`] next.
pub fn open_pd_node(
    opts: Options,
    node_id: u64,
) -> Result<Arc<AppState>, Box<dyn std::error::Error + Send + Sync>> {
    let clock: Arc<dyn TimestampSource> = Arc::new(LocalClock::new());
    AppState::open_multiraft(opts, node_id, Vec::new(), clock)
}

/// Open a node with hand-made tables and no PD, for tests. Tables get ids `1..=n` in order.
pub fn open_catalog_node(
    opts: Options,
    node_id: u64,
    voters: Vec<u64>,
    peers: HashMap<u64, String>,
    tables: Vec<(String, Regime)>,
) -> Result<Arc<AppState>, Box<dyn std::error::Error + Send + Sync>> {
    let voters = if voters.is_empty() { vec![node_id] } else { voters };
    let tables: Vec<catalog::Table> = tables
        .into_iter()
        .enumerate()
        .map(|(i, (name, regime))| catalog::Table { id: i as catalog::TableId + 1, name, regime })
        .collect();

    // No gaps: the first region starts at the start of the keyspace, and the last has no upper
    // bound.
    let mut placements = vec![RegionPlacement {
        region_id: 1,
        start: Vec::new(),
        end: catalog::table_range(catalog::DEFAULT_TABLE_ID + 1).0,
        epoch: 1,
        regime: Regime::Cp,
        voters: voters.clone(),
        peers: peers.clone(),
    }];
    for (i, t) in tables.iter().enumerate() {
        let (start, end) = catalog::table_range(t.id);
        let last = i + 1 == tables.len();
        placements.push(RegionPlacement {
            region_id: t.id as u64 + 1,
            start,
            end: if last { Vec::new() } else { end },
            epoch: 1,
            regime: t.regime,
            voters: voters.clone(),
            peers: peers.clone(),
        });
    }
    if tables.is_empty() {
        placements[0].end = Vec::new();
    }

    let clock: Arc<dyn TimestampSource> = Arc::new(LocalClock::new());
    let state = AppState::open_multiraft(opts, node_id, placements, clock)?;
    state.declare_tables(tables);
    Ok(state)
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    eprintln!("arcux-server shutting down");
}

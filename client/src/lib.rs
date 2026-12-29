//! Async gRPC client SDK: the KV RPCs plus [`Client::transact`], which runs a whole transaction.
//!
//! Three ways to connect:
//!
//! * [`Client::connect`]: one node, no routing.
//! * [`Client::connect_cluster`]: a static list of nodes, following the leader.
//! * [`Client::connect_with_pd`]: region-aware. Each key's region and owning node come from PD and
//!   are cached. A `RegionStale` or `NotLeader` reply drops the cached route, and the call retries.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arcux_rpc::kv::key_error::Kind;
use arcux_rpc::kv::kv_service_client::KvServiceClient;
use arcux_rpc::kv;
use arcux_rpc::pd;
use arcux_rpc::pd::pd_service_client::PdServiceClient;
use tonic::transport::Channel;

pub use arcux_rpc::kv::Mutation;

/// Lock lifetime used by [`Client::transact`], added to `start_ts`. PD timestamps hold milliseconds
/// above 18 logical bits, so this is about 16 seconds.
const DEFAULT_LEASE: u64 = 1 << 32;

/// How long a call keeps looking for a node to serve it. Covers an election (~600ms) and PD learning
/// of the new leader from its next heartbeat (1s).
const ROUTING_PATIENCE: Duration = Duration::from_secs(2);
/// Pause after every known node has been tried once.
const ROUTING_PAUSE: Duration = Duration::from_millis(50);

/// How often a read waits for a running transaction to release a lock, and the first wait. Each wait
/// is twice the last, about 0.6 s in all.
const MAX_LOCK_WAITS: u32 = 6;
const LOCK_WAIT: Duration = Duration::from_millis(10);

pub type Result<T> = std::result::Result<T, ClientError>;

#[derive(Debug)]
pub enum ClientError {
    /// Connection setup failed. An unreachable node usually shows up as `Rpc` or `Unreachable`
    /// instead.
    Transport(tonic::transport::Error),
    /// The RPC failed with a gRPC status.
    Rpc(tonic::Status),
    /// The server reported a conflict, a live lock or an invalid request, or the client rejected
    /// the arguments.
    Key(String),
    /// Nodes answered, but none accepted the request as leader. Usually an election is in progress,
    /// so retry shortly.
    NoLeader,
    /// Cluster mode: no node could serve the call, normally because none could be reached.
    Unreachable,
    /// No such table. Raised before the request is sent, because routing needs the table's id.
    UnknownTable(String),
    /// Direct mode: the node holds no replica of the key's region. Retrying it cannot help; connect
    /// to a replica, or use cluster or PD mode.
    NotHosted,
    /// The write was sent but never confirmed, so it may have applied or may still apply. Read the
    /// key back and decide.
    Undetermined(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::Transport(e) => write!(f, "transport error: {e}"),
            ClientError::Rpc(s) => write!(f, "rpc error: {} ({})", s.message(), s.code()),
            ClientError::Key(m) => write!(f, "key error: {m}"),
            ClientError::NoLeader => write!(f, "no leader available (election in progress?)"),
            ClientError::Unreachable => write!(f, "no arcux server reachable (is the cluster running?)"),
            ClientError::NotHosted => write!(
                f,
                "this node holds no replica of that table's region — connect to one that does, \
                 or follow the cluster (ARCUX_CLUSTER / a comma-separated ARCUX_ADDR)"
            ),
            ClientError::Undetermined(d) => write!(
                f,
                "outcome unknown — the write may or may not have applied; read the key back to \
                 find out ({d})"
            ),
            ClientError::UnknownTable(t) => {
                write!(f, "unknown table {t:?} — create it with `create table {t} <cp|ap>`")
            }
        }
    }
}

impl std::error::Error for ClientError {}

fn key_error(ke: kv::KeyError) -> ClientError {
    if let Some(Kind::Undetermined(detail)) = &ke.kind {
        return ClientError::Undetermined(detail.clone());
    }
    let msg = match ke.kind {
        Some(Kind::Conflict(c)) => format!("conflict: {}", c.detail),
        Some(Kind::Locked(l)) => format!("locked by primary {:?} (ttl {})", l.primary, l.ttl),
        Some(Kind::Invalid(s)) => format!("invalid: {s}"),
        Some(Kind::Retryable(s)) => format!("retryable: {s}"),
        Some(Kind::NotLeader(_)) => "not leader".to_string(),
        Some(Kind::RegionStale(rs)) => format!("region stale (new epoch {})", rs.new_epoch),
        Some(Kind::Undetermined(d)) => d, // handled above
        None => "unspecified key error".to_string(),
    };
    ClientError::Key(msg)
}

/// Whether the route was wrong: the region's epoch moved, or the node is not the leader.
fn is_reroute(ke: &kv::KeyError) -> bool {
    matches!(ke.kind, Some(Kind::RegionStale(_)) | Some(Kind::NotLeader(_)))
}

/// What it means to send a request twice.
#[derive(Clone, Copy, PartialEq)]
enum Effect {
    Read,
    /// A write that is safe to repeat: the second one finds the first and changes nothing.
    RepeatableWrite,
    /// A write that must not be sent again once it may have run.
    Write,
}

/// Whether the call never got an answer. The request may still have run.
fn no_answer(s: &tonic::Status) -> bool {
    std::error::Error::source(s).is_some() || s.code() == tonic::Code::DeadlineExceeded
}

/// Whether the node could not even be connected to, so the request certainly never ran.
fn never_sent(s: &tonic::Status) -> bool {
    let mut cause = std::error::Error::source(s);
    while let Some(e) = cause {
        if e.is::<tonic::ConnectError>() {
            return true;
        }
        cause = e.source();
    }
    false
}

/// Whether PD has no answer yet but should have one soon.
fn pd_not_ready(s: &tonic::Status) -> bool {
    matches!(s.code(), tonic::Code::Unavailable | tonic::Code::NotFound)
}

/// Whether a scan was refused because another node should serve it.
///
/// Any other status is the server's answer and is returned as is. Retrying it would hide the real
/// error behind "no leader".
fn wrong_node(s: &tonic::Status) -> bool {
    let m = s.message();
    m.starts_with("not the region leader") || m.starts_with("region not hosted") || m.starts_with("region stale")
}

/// A key as stored and routed: `be32(table_id) ++ key`. Must match `arcux_pd::region::table_key`.
/// Single-key and scan requests carry the bare key and table name, and the server adds the prefix
/// itself.
fn stored_key(id: TableId, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + key.len());
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(key);
    out
}

/// A cached region and the address of the node that owns it. An empty `end` is unbounded.
#[derive(Clone)]
struct CachedRegion {
    id: u64,
    start: Vec<u8>,
    end: Vec<u8>,
    epoch: u64,
    address: String,
}

impl CachedRegion {
    fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && (self.end.is_empty() || key < self.end.as_slice())
    }
}

/// Whether two half-open ranges intersect.
fn ranges_overlap(a: &CachedRegion, b: &CachedRegion) -> bool {
    let a_before_b = !a.end.is_empty() && a.end.as_slice() <= b.start.as_slice();
    let b_before_a = !b.end.is_empty() && b.end.as_slice() <= a.start.as_slice();
    !(a_before_b || b_before_a)
}

/// PD-backed routing: maps a key to its region and node. Shared across `Client` clones.
#[derive(Clone)]
struct Routing {
    pd: PdServiceClient<Channel>,
    /// Sorted by `start`, for binary search.
    cache: Arc<Mutex<Vec<CachedRegion>>>,
    /// One KV client per node address.
    pool: Arc<Mutex<HashMap<String, KvServiceClient<Channel>>>>,
    /// Used when PD reports a region with no address.
    fallback_kv: Option<String>,
}

impl Routing {
    /// The routing context and owning node's client for `key`, from the cache or PD.
    async fn resolve(&self, key: &[u8]) -> Result<(kv::Context, KvServiceClient<Channel>)> {
        if let Some(r) = self.lookup(key) {
            let client = self.client_for(&r.address)?;
            return Ok((kv::Context { region_id: r.id, region_epoch: r.epoch }, client));
        }
        let mut pd = self.pd.clone();
        let resp = pd
            .get_region(pd::GetRegionRequest { key: key.to_vec() })
            .await
            .map_err(ClientError::Rpc)?
            .into_inner();
        let region = CachedRegion {
            id: resp.region_id,
            start: resp.start_key,
            end: resp.end_key,
            epoch: resp.epoch,
            address: resp.address,
        };
        let client = self.client_for(&region.address)?;
        let ctx = kv::Context { region_id: region.id, region_epoch: region.epoch };
        self.insert(region);
        Ok((ctx, client))
    }

    fn lookup(&self, key: &[u8]) -> Option<CachedRegion> {
        let c = self.cache.lock().unwrap();
        // Only the last region starting at or before `key` can contain it.
        let idx = c.partition_point(|r| r.start.as_slice() <= key);
        if idx == 0 {
            return None;
        }
        let r = &c[idx - 1];
        if r.contains(key) {
            Some(r.clone())
        } else {
            None // gap in the cache: ask PD
        }
    }

    /// Cache a region, dropping any it overlaps.
    fn insert(&self, region: CachedRegion) {
        let mut c = self.cache.lock().unwrap();
        c.retain(|r| !ranges_overlap(r, &region));
        let pos = c.partition_point(|r| r.start < region.start);
        c.insert(pos, region);
    }

    fn invalidate(&self, key: &[u8]) {
        self.cache.lock().unwrap().retain(|r| !r.contains(key));
    }

    /// The pooled client for `address`, or for the fallback when `address` is empty.
    fn client_for(&self, address: &str) -> Result<KvServiceClient<Channel>> {
        let address = if address.is_empty() {
            self.fallback_kv
                .clone()
                .ok_or_else(|| ClientError::Key("region has no node address and no fallback".into()))?
        } else {
            address.to_string()
        };
        let mut pool = self.pool.lock().unwrap();
        if let Some(c) = pool.get(&address) {
            return Ok(c.clone());
        }
        let client = KvServiceClient::new(lazy_channel(&address)?);
        pool.insert(address, client.clone());
        Ok(client)
    }
}

/// Leader-following over a static set of endpoints. Sends to the presumed leader and moves to the
/// next endpoint when that fails. Shared across `Client` clones, so a found leader is remembered.
#[derive(Clone)]
struct ClusterRouting {
    endpoints: Vec<String>,
    /// Index into `endpoints` of the presumed leader.
    leader: Arc<Mutex<usize>>,
    /// Clients by endpoint index.
    pool: Arc<Mutex<HashMap<usize, KvServiceClient<Channel>>>>,
}

impl ClusterRouting {
    fn current(&self) -> Result<KvServiceClient<Channel>> {
        let idx = *self.leader.lock().unwrap();
        let mut pool = self.pool.lock().unwrap();
        if let Some(c) = pool.get(&idx) {
            return Ok(c.clone());
        }
        let client = KvServiceClient::new(lazy_channel(&self.endpoints[idx])?);
        pool.insert(idx, client.clone());
        Ok(client)
    }

    fn rotate(&self) {
        let mut l = self.leader.lock().unwrap();
        *l = (*l + 1) % self.endpoints.len();
    }

    fn current_endpoint(&self) -> String {
        self.endpoints[*self.leader.lock().unwrap()].clone()
    }
}

/// An async client. Cheap to `clone`: clones share connections and the routing and table caches.
#[derive(Clone)]
pub struct Client {
    /// Set in PD mode.
    routing: Option<Routing>,
    /// Set in direct mode.
    direct: Option<KvServiceClient<Channel>>,
    /// Set in cluster mode.
    cluster: Option<ClusterRouting>,
    /// Table name to id. Filled from [`list_tables`](Client::list_tables) on a miss and never
    /// invalidated, because PD never reuses an id.
    tables: Arc<Mutex<HashMap<String, TableId>>>,
}

/// A table's id. Mirrors `arcux_pd::region::TableId` to avoid depending on PD.
pub type TableId = u32;

/// The built-in table an empty name resolves to. Its id is fixed.
const DEFAULT_TABLE_ID: TableId = 0;
const DEFAULT_TABLE_NAME: &str = "default";

fn seeded_tables() -> Arc<Mutex<HashMap<String, TableId>>> {
    let mut m = HashMap::new();
    m.insert(String::new(), DEFAULT_TABLE_ID);
    m.insert(DEFAULT_TABLE_NAME.to_string(), DEFAULT_TABLE_ID);
    Arc::new(Mutex::new(m))
}

impl Client {
    /// Direct mode: use the single node at `uri` (e.g. `"http://127.0.0.1:50051"`). The connection
    /// is made on the first request, so the server need not be up yet.
    pub fn connect(uri: impl Into<String>) -> Result<Client> {
        let channel = lazy_channel(&uri.into())?;
        Ok(Client {
            routing: None,
            direct: Some(KvServiceClient::new(channel)),
            cluster: None,
            tables: seeded_tables(),
        })
    }

    /// Cluster mode: follow the leader across a static list of node URIs. Reads and single-key
    /// writes move to the next node on a `NotLeader` reply or an unreachable node.
    pub fn connect_cluster(endpoints: Vec<String>) -> Result<Client> {
        if endpoints.is_empty() {
            return Err(ClientError::Key("connect_cluster needs at least one endpoint".into()));
        }
        Ok(Client {
            routing: None,
            direct: None,
            cluster: Some(ClusterRouting {
                endpoints,
                leader: Arc::new(Mutex::new(0)),
                pool: Arc::new(Mutex::new(HashMap::new())),
            }),
            tables: seeded_tables(),
        })
    }

    /// The endpoint presumed to be the leader. `None` outside cluster mode.
    pub fn current_endpoint(&self) -> Option<String> {
        self.cluster.as_ref().map(|c| c.current_endpoint())
    }

    /// PD mode: send each request to the node that owns its key, as reported by PD. A stale route
    /// or a dead node makes the client ask PD again. `kv_uri` is used only for
    /// regions PD reports without an address.
    pub fn connect_with_pd(kv_uri: impl Into<String>, pd_uri: impl Into<String>) -> Result<Client> {
        let pd = PdServiceClient::new(lazy_channel(&pd_uri.into())?);
        let routing = Routing {
            pd,
            cache: Arc::new(Mutex::new(Vec::new())),
            pool: Arc::new(Mutex::new(HashMap::new())),
            fallback_kv: Some(kv_uri.into()),
        };
        Ok(Client { routing: Some(routing), direct: None, cluster: None, tables: seeded_tables() })
    }

    /// The routing context (PD mode only) and the client to send `key`'s request to.
    async fn prepare(&self, key: &[u8]) -> Result<(Option<kv::Context>, KvServiceClient<Channel>)> {
        if let Some(c) = &self.cluster {
            return Ok((None, c.current()?));
        }
        match &self.routing {
            Some(r) => {
                let (ctx, client) = r.resolve(key).await?;
                Ok((Some(ctx), client))
            }
            None => Ok((None, self.direct.clone().expect("direct client present"))),
        }
    }

    /// Give up on the current route: next node in cluster mode, drop the cached region in PD mode,
    /// nothing in direct mode.
    fn invalidate(&self, key: &[u8]) {
        if let Some(c) = &self.cluster {
            c.rotate();
        } else if let Some(r) = &self.routing {
            r.invalidate(key);
        }
    }

    /// Handle a `NotLeader`/`RegionStale` reply so the caller can retry. In direct mode
    /// `RegionStale` fails at once: there is no other node to try, and retrying would end in a
    /// misleading `NoLeader`.
    fn reroute(&self, key: &[u8], ke: &kv::KeyError) -> Result<()> {
        let direct = self.cluster.is_none() && self.routing.is_none();
        if direct && matches!(ke.kind, Some(Kind::RegionStale(_))) {
            return Err(ClientError::NotHosted);
        }
        self.invalidate(key);
        Ok(())
    }

    /// Run a call that any node can answer. In cluster mode, each endpoint is tried once until one
    /// responds. The call must be safe to repeat, because a timed-out attempt may have run.
    async fn on_any_node<T, F, Fut>(&mut self, mut call: F) -> Result<T>
    where
        F: FnMut(KvServiceClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, tonic::Status>>,
    {
        let attempts = self.cluster.as_ref().map_or(1, |c| c.endpoints.len().max(1));
        for _ in 0..attempts {
            let (_ctx, kv) = self.prepare(b"").await?;
            match call(kv).await {
                Ok(v) => return Ok(v),
                Err(s) if self.cluster.is_some() && no_answer(&s) => {
                    self.invalidate(b"");
                }
                Err(s) => return Err(ClientError::Rpc(s)),
            }
        }
        Err(ClientError::Unreachable)
    }

    /// Send a request to the node serving `key`, following redirects and skipping dead nodes.
    /// `error` finds the key error in a reply. An error that a retry cannot fix is left for the
    /// caller.
    async fn routed<T, F, Fut>(
        &mut self,
        key: &[u8],
        effect: Effect,
        error: fn(&T) -> Option<&kv::KeyError>,
        mut call: F,
    ) -> Result<T>
    where
        F: FnMut(Option<kv::Context>, KvServiceClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = std::result::Result<tonic::Response<T>, tonic::Status>>,
    {
        let can_reroute = self.cluster.is_some() || self.routing.is_some();
        let mut reached_a_node = false;
        // Why an earlier attempt may have taken effect without our knowing.
        let mut unknown: Option<String> = None;
        let started = Instant::now();
        let nodes = self.cluster.as_ref().map_or(1, |c| c.endpoints.len());
        for attempt in 1.. {
            if attempt > nodes && (attempt - 1) % nodes == 0 {
                if started.elapsed() > ROUTING_PATIENCE {
                    break;
                }
                tokio::time::sleep(ROUTING_PAUSE).await;
            }
            let (context, kv) = match self.prepare(key).await {
                Ok(route) => route,
                // PD itself may be electing a leader, or not know the region's yet.
                Err(ClientError::Rpc(s)) if no_answer(&s) || pd_not_ready(&s) => continue,
                Err(e) => return Err(e),
            };
            match call(context, kv).await {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    match error(&reply) {
                        Some(ke) if is_reroute(ke) => self.reroute(key, ke)?,
                        Some(kv::KeyError { kind: Some(Kind::Undetermined(why)) })
                            if effect == Effect::RepeatableWrite =>
                        {
                            unknown = Some(why.clone());
                            self.invalidate(key);
                        }
                        _ => return Ok(reply),
                    }
                    reached_a_node = true;
                }
                Err(s) if no_answer(&s) => {
                    self.invalidate(key);
                    if effect != Effect::Read && !never_sent(&s) {
                        unknown = Some(s.message().to_string());
                        if effect == Effect::Write {
                            break;
                        }
                    } else if !can_reroute {
                        return Err(ClientError::Rpc(s));
                    }
                }
                Err(s) if can_reroute && wrong_node(&s) => {
                    reached_a_node = true;
                    self.invalidate(key);
                }
                Err(s) => return Err(ClientError::Rpc(s)),
            }
        }
        Err(match unknown {
            Some(why) => ClientError::Undetermined(why),
            None if reached_a_node => ClientError::NoLeader,
            None => ClientError::Unreachable,
        })
    }

    /// Deal with a lock that blocks a read of `key` (both stored keys). Finds the transaction's
    /// fate from its primary key, and finishes or rolls back its write to `key`. Returns `false` if
    /// the transaction is still running.
    async fn resolve_lock(&mut self, key: &[u8], lock: &kv::Locked) -> Result<bool> {
        let now_ts = self.begin().await?;
        let (primary, start_ts) = (lock.primary.clone(), lock.lock_ts);
        let status = self
            .routed(&lock.primary, Effect::RepeatableWrite, |r: &kv::CheckTxnStatusResponse| r.error.as_ref(), |context, mut kv| {
                let primary = primary.clone();
                async move {
                    kv.check_txn_status(kv::CheckTxnStatusRequest { primary, start_ts, now_ts, context }).await
                }
            })
            .await?;
        let fate = status.fate();
        if let Some(ke) = status.error {
            return Err(key_error(ke));
        }
        let commit_ts = match fate {
            kv::TxnFate::Committed => status.commit_ts,
            kv::TxnFate::RolledBack => 0, // `ResolveLock` reads 0 as "roll back"
            _ => return Ok(false),
        };
        self.resolve(vec![key.to_vec()], start_ts, commit_ts).await?;
        Ok(true)
    }

    /// Finish the transaction `start_ts` on one region's `keys`: commit them at `commit_ts`, or roll
    /// them back if it is 0. Keys it no longer locks are left alone.
    async fn resolve(&mut self, keys: Vec<Vec<u8>>, start_ts: u64, commit_ts: u64) -> Result<()> {
        let Some(route_key) = keys.first().cloned() else { return Ok(()) };
        let resolved = self
            .routed(&route_key, Effect::RepeatableWrite, |r: &kv::ResolveLockResponse| r.error.as_ref(), |context, mut kv| {
                let keys = keys.clone();
                async move { kv.resolve_lock(kv::ResolveLockRequest { keys, start_ts, commit_ts, context }).await }
            })
            .await?;
        match resolved.error {
            None => Ok(()),
            Some(ke) => Err(key_error(ke)),
        }
    }

    /// After a read was blocked by `error`, make it worth trying again: resolve an abandoned lock,
    /// or give a running transaction a moment to finish. Fails with `error` once `tries` runs out,
    /// or if it is not about a lock. `key` is used if the lock does not name its key.
    async fn unblock_read(&mut self, key: &[u8], error: kv::KeyError, tries: &mut u32) -> Result<()> {
        let Some(Kind::Locked(lock)) = &error.kind else { return Err(key_error(error)) };
        if *tries == MAX_LOCK_WAITS {
            return Err(key_error(error));
        }
        *tries += 1;
        let key = if lock.key.is_empty() { key } else { &lock.key };
        if !self.resolve_lock(key, lock).await? {
            tokio::time::sleep(LOCK_WAIT * 2u32.pow(*tries - 1)).await;
        }
        Ok(())
    }

    /// Allocate a transaction's `start_ts`.
    pub async fn begin(&mut self) -> Result<u64> {
        self.on_any_node(|mut kv| async move {
            kv.begin(kv::BeginRequest {}).await.map(|r| r.into_inner().start_ts)
        })
        .await
    }

    /// Prewrite one region's mutations, returning the first per-key error. `primary` is the whole
    /// transaction's and may be in another region. `ttl` is an absolute expiry timestamp, not a
    /// duration.
    pub async fn prewrite(
        &mut self,
        start_ts: u64,
        primary: Vec<u8>,
        mutations: Vec<Mutation>,
        ttl: u64,
    ) -> Result<()> {
        let Some(route_key) = mutations.first().map(|m| m.key.clone()) else { return Ok(()) };
        let req = kv::PrewriteRequest { start_ts, primary, mutations, ttl, context: None };
        let resp = self
            .routed(&route_key, Effect::RepeatableWrite, |r: &kv::PrewriteResponse| r.errors.first(), |context, mut kv| {
                let req = kv::PrewriteRequest { context, ..req.clone() };
                async move { kv.prewrite(req).await }
            })
            .await?;
        match resp.errors.into_iter().next() {
            Some(ke) => Err(key_error(ke)),
            None => Ok(()),
        }
    }

    /// Commit a prewritten transaction and return its `commit_ts`. Routed on the primary key.
    pub async fn commit(
        &mut self,
        start_ts: u64,
        primary: Vec<u8>,
        keys: Vec<Vec<u8>>,
    ) -> Result<u64> {
        let req = kv::CommitRequest { start_ts, primary, keys, context: None };
        let resp = self
            .routed(&req.primary, Effect::RepeatableWrite, |r: &kv::CommitResponse| r.error.as_ref(), |context, mut kv| {
                let req = kv::CommitRequest { context, ..req.clone() };
                async move { kv.commit(req).await }
            })
            .await?;
        match resp.error {
            Some(ke) => Err(key_error(ke)),
            None => Ok(resp.commit_ts),
        }
    }

    /// Read the latest value. The server picks the `read_ts`.
    pub async fn get(&mut self, table: impl Into<String>, key: impl Into<Vec<u8>>) -> Result<Option<Vec<u8>>> {
        self.get_at(table, key, 0).await
    }

    /// The id `table`'s keys are stored under. On a cache miss, refreshes once from the server,
    /// then fails with [`ClientError::UnknownTable`].
    pub async fn table_id(&mut self, table: &str) -> Result<TableId> {
        if let Some(id) = self.tables.lock().unwrap().get(table).copied() {
            return Ok(id);
        }
        // The lock is not held across the await. Concurrent refreshes are harmless.
        let listed = self.list_tables().await?;
        {
            let mut cache = self.tables.lock().unwrap();
            for (id, name, _) in &listed {
                cache.insert(name.clone(), *id);
            }
        }
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .copied()
            .ok_or_else(|| ClientError::UnknownTable(table.to_string()))
    }

    /// Build a put for [`transact`](Self::transact).
    pub async fn put_mutation(
        &mut self,
        table: &str,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Result<Mutation> {
        let id = self.table_id(table).await?;
        Ok(Mutation {
            op: kv::Op::Put as i32,
            key: stored_key(id, &key.into()),
            value: value.into(),
        })
    }

    /// Build a delete for [`transact`](Self::transact).
    pub async fn delete_mutation(
        &mut self,
        table: &str,
        key: impl Into<Vec<u8>>,
    ) -> Result<Mutation> {
        let id = self.table_id(table).await?;
        Ok(Mutation { op: kv::Op::Delete as i32, key: stored_key(id, &key.into()), value: vec![] })
    }

    /// Snapshot read at `read_ts`. 0 lets the server pick the current time.
    pub async fn get_at(
        &mut self,
        table: impl Into<String>,
        key: impl Into<Vec<u8>>,
        read_ts: u64,
    ) -> Result<Option<Vec<u8>>> {
        let table = table.into();
        let bare_key = key.into();
        let key = stored_key(self.table_id(&table).await?, &bare_key);
        let req = kv::GetRequest { key: bare_key, read_ts, context: None, table };
        let mut lock_waits = 0;
        loop {
            let resp = self
                .routed(&key, Effect::Read, |r: &kv::GetResponse| r.error.as_ref(), |context, mut kv| {
                    let req = kv::GetRequest { context, ..req.clone() };
                    async move { kv.get(req).await }
                })
                .await?;
            match resp.error {
                Some(ke) => self.unblock_read(&key, ke, &mut lock_waits).await?,
                None => return Ok(resp.found.then_some(resp.value)),
            }
        }
    }

    /// Write one key in its own transaction and return the `commit_ts`.
    pub async fn put(
        &mut self,
        table: impl Into<String>,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Result<u64> {
        let table = table.into();
        let bare_key = key.into();
        let key = stored_key(self.table_id(&table).await?, &bare_key);
        let req = kv::PutRequest { key: bare_key, value: value.into(), context: None, table };
        let resp = self
            .routed(&key, Effect::Write, |r: &kv::PutResponse| r.error.as_ref(), |context, mut kv| {
                let req = kv::PutRequest { context, ..req.clone() };
                async move { kv.put(req).await }
            })
            .await?;
        match resp.error {
            Some(ke) => Err(key_error(ke)),
            None => Ok(resp.commit_ts),
        }
    }

    /// Delete one key in its own transaction and return the `commit_ts`.
    pub async fn delete(&mut self, table: impl Into<String>, key: impl Into<Vec<u8>>) -> Result<u64> {
        let table = table.into();
        let bare_key = key.into();
        let key = stored_key(self.table_id(&table).await?, &bare_key);
        let req = kv::DeleteRequest { key: bare_key, context: None, table };
        let resp = self
            .routed(&key, Effect::Write, |r: &kv::DeleteResponse| r.error.as_ref(), |context, mut kv| {
                let req = kv::DeleteRequest { context, ..req.clone() };
                async move { kv.delete(req).await }
            })
            .await?;
        match resp.error {
            Some(ke) => Err(key_error(ke)),
            None => Ok(resp.commit_ts),
        }
    }

    /// Create a table and its region, with no restart. Any node can take the call. Returns `(table
    /// id, region id, region start, region end)`.
    pub async fn create_table(
        &mut self,
        name: impl Into<String>,
        regime: kv::Regime,
    ) -> Result<(TableId, u64, Vec<u8>, Vec<u8>)> {
        let name = name.into();
        // Safe to repeat: re-creating a table with the same regime returns the existing table.
        let req = kv::CreateTableRequest { name: name.clone(), regime: regime as i32 };
        let resp = self
            .on_any_node(|mut kv| {
                let req = req.clone();
                async move { kv.create_table(req).await.map(|r| r.into_inner()) }
            })
            .await?;
        let region =
            resp.region.ok_or_else(|| ClientError::Key("create_table: no region in response".into()))?;
        // The caller will likely write next, so save it a `ListTables` round trip.
        self.tables.lock().unwrap().insert(name, resp.table_id);
        Ok((resp.table_id, region.id, region.start_key, region.end_key))
    }

    /// Every table with its id and regime, sorted by name, including `default`. This is the
    /// answering node's latest copy of PD's catalog.
    pub async fn list_tables(&mut self) -> Result<Vec<(TableId, String, kv::Regime)>> {
        let resp = self
            .on_any_node(|mut kv| async move {
                kv.list_tables(kv::ListTablesRequest {}).await.map(|r| r.into_inner())
            })
            .await?;
        Ok(resp
            .tables
            .into_iter()
            .map(|t| (t.id, t.name, kv::Regime::try_from(t.regime).unwrap_or(kv::Regime::Cp)))
            .collect())
    }

    /// Scan `[start_key, end_key)` within `table` (`""` is `default`). An empty `end_key` runs to
    /// the end of the table, and `limit` 0 is unlimited. Keys come back without the table prefix.
    pub async fn scan(
        &mut self,
        table: impl Into<String>,
        start_key: impl Into<Vec<u8>>,
        end_key: impl Into<Vec<u8>>,
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let table = table.into();
        let start_key = start_key.into();
        // Route on the table-prefixed key. A bare empty key would route to the first region of the
        // keyspace, whatever the table.
        let route_key = stored_key(self.table_id(&table).await?, &start_key);
        let end_key = end_key.into();
        let req = kv::ScanRequest { start_key, end_key, limit, read_ts: 0, context: None, table };
        let mut lock_waits = 0;
        loop {
            let resp = self
                .routed(&route_key, Effect::Read, |r: &kv::ScanResponse| r.error.as_ref(), |context, mut kv| {
                    let req = kv::ScanRequest { context, ..req.clone() };
                    async move { kv.scan(req).await }
                })
                .await?;
            match resp.error {
                Some(ke) => self.unblock_read(&route_key, ke, &mut lock_waits).await?,
                None => return Ok(resp.pairs.into_iter().map(|p| (p.key, p.value)).collect()),
            }
        }
    }

    /// Run a whole transaction over `mutations` and return its `commit_ts`. They may be in several
    /// CP tables. The first is the primary: its commit decides the whole transaction.
    pub async fn transact(&mut self, mutations: Vec<Mutation>) -> Result<u64> {
        let Some(primary) = mutations.first().map(|m| m.key.clone()) else {
            return Err(ClientError::Key("empty transaction".to_string()));
        };
        // Each region replicates only its own data, so it gets only its own part. A table is one
        // region, and its id leads the key. The primary's part stays first.
        let mut parts: Vec<Vec<Mutation>> = Vec::new();
        for m in mutations {
            match parts.iter_mut().find(|p| table_of(&p[0].key) == table_of(&m.key)) {
                Some(part) => part.push(m),
                None => parts.push(vec![m]),
            }
        }
        let keys: Vec<Vec<Vec<u8>>> =
            parts.iter().map(|part| part.iter().map(|m| m.key.clone()).collect()).collect();

        let start_ts = self.begin().await?;
        let ttl = start_ts.saturating_add(DEFAULT_LEASE);
        for (i, part) in parts.into_iter().enumerate() {
            if let Err(e) = self.prewrite(start_ts, primary.clone(), part, ttl).await {
                // Free the keys now. If this fails, readers roll them back once the lease expires.
                for locked in &keys[..=i] {
                    let _ = self.resolve(locked.clone(), start_ts, 0).await;
                }
                return Err(e);
            }
        }
        let commit_ts = self.commit(start_ts, primary, keys[0].clone()).await?;
        for rest in &keys[1..] {
            // Already committed. If this fails, readers finish it from the primary.
            let _ = self.resolve(rest.clone(), start_ts, commit_ts).await;
        }
        Ok(commit_ts)
    }
}

/// The table id at the front of a stored key.
fn table_of(stored_key: &[u8]) -> &[u8] {
    &stored_key[..stored_key.len().min(4)]
}

/// How long to wait for one request before giving up on its node. Well above a slow fsync (hundreds
/// of ms) or an election (~600ms). Without it, a hung node would block callers forever.
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

fn lazy_channel(uri: &str) -> Result<Channel> {
    Ok(Channel::from_shared(uri.to_string())
        .map_err(|e| ClientError::Key(format!("invalid endpoint: {e}")))?
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(RPC_TIMEOUT)
        .connect_lazy())
}

//! PD's state as a replicated state machine: the timestamp high-water, node placement, and the
//! table catalog. A new leader resumes from the committed state, so no timestamp is ever reissued.
//! This module is transport-free; [`crate::raft_group`] runs it over gRPC.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arcux_raft::{Config, EntryType, MemStorage, Message, ProposeError, RaftNode, Storage};

use crate::cluster::{
    get_ids, get_replica_set, health_of, health_tag, put_ids, put_replica_set, regime_of, regime_tag, Heard, Table,
};
use crate::persist::{get_bytes, get_u32, get_u64, put_bytes};
use crate::region::{
    table_id_of, table_prefix, RegionRegistry, TableId, DEFAULT_TABLE_ID, DEFAULT_TABLE_NAME,
};
use crate::{Health, Membership, PlacedRegion, Regime, ReplicaSet};

/// How far a `ReserveTs` raises the high-water. Larger means fewer Raft round trips, but more
/// timestamps skipped on a failover.
const RESERVE_WINDOW: u64 = 1 << 16;

/// Marks the snapshot's node-store section. An older snapshot has `next_id` here, which cannot
/// realistically equal this value.
const STORES_TAG: &[u8; 8] = b"arcuxSTR";

pub const DEFAULT_REPLICAS: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PdCmd {
    /// Committed before the leader serves any timestamp below `upper`.
    ReserveTs { upper: u64 },
    /// A name that already exists is a no-op.
    DeclareTable { name: String, regime: Regime },
    /// `now` is the leader's wall clock in ms, which tells this heartbeat from the last.
    Heartbeat {
        node_id: u64,
        address: String,
        regions: Vec<ReplicaSet>,
        now: u64,
        /// Empty if the node sent none. The first one seen for a node id is bound to it for good.
        store_id: String,
    },
    /// Through the log, because every replica must agree on who founds and who is replaced.
    Mark(Heard),
}

impl PdCmd {
    /// Serialize to a Raft entry payload: a `u8` tag, then the fields. Integers are big-endian, and
    /// `bytes` is a `u32` length plus data.
    ///
    /// ```text
    /// 1 ReserveTs     upper:u64
    /// 2 Heartbeat     node_id:u64  now:u64  address:bytes  n:u32  region*n  store_id:bytes
    /// 3 DeclareTable  name:bytes  regime:u8
    /// 4 Mark          node_id:u64  last_seen:u64  health:u8
    /// ```
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            PdCmd::ReserveTs { upper } => {
                out.push(1);
                out.extend_from_slice(&upper.to_be_bytes());
            }
            PdCmd::Mark((node_id, last_seen, health)) => {
                out.push(4);
                out.extend_from_slice(&node_id.to_be_bytes());
                out.extend_from_slice(&last_seen.to_be_bytes());
                out.push(health_tag(*health));
            }
            PdCmd::DeclareTable { name, regime } => {
                out.push(3);
                put_bytes(&mut out, name.as_bytes());
                out.push(regime_tag(*regime));
            }
            PdCmd::Heartbeat { node_id, address, regions, now, store_id } => {
                out.push(2);
                out.extend_from_slice(&node_id.to_be_bytes());
                out.extend_from_slice(&now.to_be_bytes());
                put_bytes(&mut out, address.as_bytes());
                out.extend_from_slice(&(regions.len() as u32).to_be_bytes());
                for rs in regions {
                    put_replica_set(&mut out, rs);
                }
                // Must stay last: older log entries end after the regions, and decode as "no
                // store".
                put_bytes(&mut out, store_id.as_bytes());
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<PdCmd> {
        let mut pos = 0;
        let tag = *bytes.get(pos)?;
        pos += 1;
        match tag {
            1 => Some(PdCmd::ReserveTs { upper: get_u64(bytes, &mut pos)? }),
            4 => Some(PdCmd::Mark((
                get_u64(bytes, &mut pos)?,
                get_u64(bytes, &mut pos)?,
                health_of(*bytes.get(pos)?)?,
            ))),
            3 => {
                let name = String::from_utf8(get_bytes(bytes, &mut pos)?.to_vec()).ok()?;
                let regime = regime_of(*bytes.get(pos)?)?;
                Some(PdCmd::DeclareTable { name, regime })
            }
            2 => {
                let node_id = get_u64(bytes, &mut pos)?;
                let now = get_u64(bytes, &mut pos)?;
                let address = String::from_utf8(get_bytes(bytes, &mut pos)?.to_vec()).ok()?;
                let n = get_u32(bytes, &mut pos)? as usize;
                let mut regions = Vec::with_capacity(n);
                for _ in 0..n {
                    regions.push(get_replica_set(bytes, &mut pos)?);
                }
                let store_id = if pos < bytes.len() {
                    String::from_utf8(get_bytes(bytes, &mut pos)?.to_vec()).ok()?
                } else {
                    String::new()
                };
                Some(PdCmd::Heartbeat { node_id, address, regions, now, store_id })
            }
            _ => None,
        }
    }
}

#[derive(Clone, Default)]
struct RegionMembers {
    voters: Vec<u64>,
    /// The region's log index `voters` is committed as of; 0 at founding.
    index: u64,
}

pub struct PdFsm {
    members: Membership,
    /// Above every timestamp handed out. Never decreases.
    tso_upper: AtomicU64,
    /// Deterministic, so every replica carves identical regions with identical ids.
    regions: RegionRegistry,
    /// In declaration order. A region's regime comes from here, through its table id.
    catalog: Mutex<Vec<Table>>,
    /// Bumped only inside [`PdFsm::apply`], so every replica allocates the same ids.
    next_table_id: AtomicU32,
    /// Nodes ignore an assignment whose version they have already applied.
    version: AtomicU64,
    /// Each region's actual Raft voters, by region id.
    ///
    /// Set when the region is founded, then only from its leader's reports. Recomputing it from the
    /// live nodes could found the same region twice with different voters.
    ///
    /// An AP region has no leader to report, so PD adds replicas here. It never removes one: a lost
    /// node may hold writes that no other node has.
    region_members: Mutex<BTreeMap<u64, RegionMembers>>,
    /// Bound once and never rebound, so a second process or a reused disk cannot vote as that node.
    stores: Mutex<BTreeMap<u64, String>>,
    /// The voter count each region grows to. Not replicated, so every PD replica must be started
    /// with the same value.
    replicas: AtomicUsize,
}

impl PdFsm {
    pub fn new() -> PdFsm {
        PdFsm {
            members: Membership::new(),
            tso_upper: AtomicU64::new(0),
            regions: RegionRegistry::in_memory(),
            catalog: Mutex::new(vec![Table {
                id: DEFAULT_TABLE_ID,
                name: DEFAULT_TABLE_NAME.to_string(),
                regime: Regime::Cp,
            }]),
            next_table_id: AtomicU32::new(DEFAULT_TABLE_ID + 1),
            // Not 0: a node reads version 0 as "PD holds no catalog".
            version: AtomicU64::new(1),
            region_members: Mutex::new(BTreeMap::new()),
            stores: Mutex::new(BTreeMap::new()),
            replicas: AtomicUsize::new(DEFAULT_REPLICAS),
        }
    }

    pub fn set_replicas(&self, n: usize) {
        self.replicas.store(n.max(1), Ordering::SeqCst);
    }

    /// Sent with an assignment, because `desired` cannot tell a complete one-node cluster from the
    /// first node of three.
    pub fn replicas(&self) -> usize {
        self.replicas.load(Ordering::SeqCst)
    }

    /// A malformed or empty payload, such as an election no-op, is ignored.
    pub fn apply(&self, bytes: &[u8]) {
        let Some(cmd) = PdCmd::decode(bytes) else { return };
        match cmd {
            // `fetch_max` keeps the high-water monotonic if entries are re-applied after a restart.
            PdCmd::ReserveTs { upper } => {
                self.tso_upper.fetch_max(upper, Ordering::SeqCst);
            }
            PdCmd::Heartbeat { node_id, address, regions, now, store_id } => {
                // A conflicting store that raced past the service's check must not take over the
                // address.
                if self.store_conflict(node_id, &store_id).is_some() {
                    return;
                }
                if !store_id.is_empty() {
                    self.stores.lock().expect("stores poisoned").entry(node_id).or_insert(store_id);
                }
                self.bumping_version(|| {
                    self.adopt_voters(node_id, &regions);
                    let restarted = regions.is_empty();
                    self.members.heartbeat(node_id, address, regions, now);
                    if restarted {
                        // It may have been replaced in some of its regions while it was away.
                        let still = self.member_of(node_id);
                        self.members.retain_regions(node_id, |r| still.contains(&r.id));
                    }
                    self.found_and_grow_regions();
                });
            }
            PdCmd::Mark(heard) => self.bumping_version(|| {
                if self.members.mark(heard) {
                    match heard.2 {
                        Health::Lost => eprintln!("[pd] node {} is lost: replacing its replicas", heard.0),
                        _ => eprintln!("[pd] node {} is down: no heartbeat", heard.0),
                    }
                    self.found_and_grow_regions();
                }
            }),
            PdCmd::DeclareTable { name, regime } => {
                self.declare_table(name, regime);
                self.found_and_grow_regions();
            }
        }
    }

    /// Run `change`, and bump the catalog version if it altered what nodes are told.
    fn bumping_version(&self, change: impl FnOnce()) {
        let told = || {
            let regions: Vec<_> =
                self.assignment().into_iter().map(|rs| (rs.region.id, rs.voters, rs.desired)).collect();
            (self.node_addrs(), regions)
        };
        let before = told();
        change();
        if told() != before {
            self.version.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Give every region with no members its founding voters: the first `replicas` live nodes. Give
    /// each AP region that is short of `replicas` more live nodes.
    fn found_and_grow_regions(&self) {
        let (live, lost) = (self.members.nodes_in(Health::Live), self.members.nodes_in(Health::Lost));
        let mut members = self.region_members.lock().expect("members poisoned");
        for region in self.regions.list() {
            let voters = &mut members.entry(region.id).or_default().voters;
            if !voters.is_empty() && self.regime_for(&region.start) == Regime::Cp {
                continue; // its leader changes it, by Raft membership change
            }
            for id in &live {
                if voters.iter().filter(|v| !lost.contains(v)).count() >= self.replicas() {
                    break;
                }
                if !voters.contains(id) {
                    voters.push(*id);
                }
            }
        }
    }

    /// Adopt the voters a node reports for the CP regions it leads. The highest log index is the
    /// newest report, which rules out a deposed leader's.
    fn adopt_voters(&self, node_id: u64, reported: &[ReplicaSet]) {
        let known = self.regions.list();
        let mut members = self.region_members.lock().expect("members poisoned");
        for rs in reported.iter().filter(|rs| rs.voters.contains(&node_id)) {
            let Some(region) = known.iter().find(|r| r.id == rs.region.id) else { continue };
            let current = members.entry(region.id).or_default();
            if rs.voters_index > current.index && self.regime_for(&region.start) == Regime::Cp {
                let mut voters = rs.voters.clone();
                voters.sort_unstable();
                *current = RegionMembers { voters, index: rs.voters_index };
            }
        }
    }

    fn member_of(&self, node_id: u64) -> Vec<u64> {
        let members = self.region_members.lock().expect("members poisoned");
        members.iter().filter(|(_, m)| m.voters.contains(&node_id)).map(|(id, _)| *id).collect()
    }

    /// The replicas PD wants for a region.
    ///
    /// CP: its members, with lost ones replaced by live nodes, and more added up to `replicas`. A
    /// lost member stays until there is a node to take its place.
    ///
    /// AP: its members that are not lost, because waiting for a lost one slows every read. If it
    /// returns, it is a replica again and hands over any writes only it has.
    fn desired(&self, regime: Regime, members: &[u64], live: &[u64], lost: &[u64]) -> Vec<u64> {
        let (gone, mut desired): (Vec<u64>, Vec<u64>) = members.iter().partition(|v| lost.contains(v));
        if regime == Regime::Ap {
            return if desired.is_empty() { gone } else { desired };
        }
        for id in live.iter().chain(&gone) {
            if desired.len() >= self.replicas() {
                break;
            }
            if !desired.contains(id) {
                desired.push(*id);
            }
        }
        desired
    }

    /// Allocate a table id and carve its range out of the last region, which holds no keys yet. One
    /// split at `be32(id)` leaves no gaps.
    fn declare_table(&self, name: String, regime: Regime) {
        if name.is_empty() || name == DEFAULT_TABLE_NAME {
            return; // both name the built-in default table, which is never re-declarable
        }
        let id = {
            let mut catalog = self.catalog.lock().expect("catalog poisoned");
            // Check the name before allocating, so re-applying an entry cannot consume an id.
            if catalog.iter().any(|t| t.name == name) {
                return;
            }
            let id = self.next_table_id.load(Ordering::SeqCst);
            if id == TableId::MAX {
                return; // exhausted — refuse rather than wrap onto `default`
            }
            self.next_table_id.store(id + 1, Ordering::SeqCst);
            catalog.push(Table { id, name, regime });
            id
        };

        let _ = self.regions.split(&table_prefix(id));
        self.version.fetch_add(1, Ordering::SeqCst);
    }

    /// The store bound to `node_id`, if it differs from `store_id`: the heartbeat then comes from
    /// the wrong data directory.
    pub fn store_conflict(&self, node_id: u64, store_id: &str) -> Option<String> {
        if store_id.is_empty() {
            return None;
        }
        let stores = self.stores.lock().expect("stores poisoned");
        stores.get(&node_id).filter(|bound| bound.as_str() != store_id).cloned()
    }

    pub fn catalog_version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// Nodes reconcile against this.
    pub fn assignment(&self) -> Vec<ReplicaSet> {
        let (live, lost) = (self.members.nodes_in(Health::Live), self.members.nodes_in(Health::Lost));
        let members = self.region_members.lock().expect("members poisoned").clone();
        self.regions
            .list()
            .into_iter()
            .map(|region| {
                let regime = self.regime_for(&region.start);
                let RegionMembers { voters, index } = members.get(&region.id).cloned().unwrap_or_default();
                let desired = self.desired(regime, &voters, &live, &lost);
                ReplicaSet { region, regime, voters, desired, voters_index: index }
            })
            .collect()
    }

    /// An id with no catalog entry is `Cp`, the stronger guarantee.
    pub fn regime_for(&self, key: &[u8]) -> Regime {
        let id = table_id_of(key);
        self.catalog
            .lock()
            .expect("catalog poisoned")
            .iter()
            .find(|t| t.id == id)
            .map(|t| t.regime)
            .unwrap_or(Regime::Cp)
    }

    pub fn catalog(&self) -> Vec<Table> {
        let mut out = self.catalog.lock().expect("catalog poisoned").clone();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn table_id(&self, name: &str) -> Option<TableId> {
        let name = if name.is_empty() { DEFAULT_TABLE_NAME } else { name };
        self.catalog.lock().expect("catalog poisoned").iter().find(|t| t.name == name).map(|t| t.id)
    }

    pub fn next_table_id(&self) -> TableId {
        self.next_table_id.load(Ordering::SeqCst)
    }

    pub fn tso_upper(&self) -> u64 {
        self.tso_upper.load(Ordering::SeqCst)
    }

    pub fn node_addrs(&self) -> Vec<(u64, String)> {
        self.members.node_addrs()
    }

    /// `tso_upper` must be exact, or a new leader could reissue timestamps. Heartbeats do not
    /// rebuild the catalog, regions, version or voters, so they must be here too.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.tso_upper().to_be_bytes());
        self.members.encode_into(&mut out);

        out.extend_from_slice(&self.catalog_version().to_be_bytes());
        out.extend_from_slice(&self.next_table_id().to_be_bytes());
        let catalog = self.catalog.lock().expect("catalog poisoned").clone();
        out.extend_from_slice(&(catalog.len() as u32).to_be_bytes());
        for t in &catalog {
            put_bytes(&mut out, t.name.as_bytes());
            out.push(regime_tag(t.regime));
            out.extend_from_slice(&t.id.to_be_bytes());
        }
        let members = self.region_members.lock().expect("members poisoned").clone();
        out.extend_from_slice(&(members.len() as u32).to_be_bytes());
        for (region, m) in &members {
            out.extend_from_slice(&region.to_be_bytes());
            put_ids(&mut out, &m.voters);
            out.extend_from_slice(&m.index.to_be_bytes());
        }
        let stores = self.stores.lock().expect("stores poisoned").clone();
        out.extend_from_slice(STORES_TAG);
        out.extend_from_slice(&(stores.len() as u32).to_be_bytes());
        for (node, store) in &stores {
            out.extend_from_slice(&node.to_be_bytes());
            put_bytes(&mut out, store.as_bytes());
        }
        // Must stay last: `restore` gives the rest of the buffer to the region table.
        self.regions.encode_into(&mut out);
        out
    }

    /// Uses `fetch_max`, so an older snapshot cannot move the counters back. Returns `false` on a
    /// malformed image, which changes nothing.
    pub fn restore(&self, bytes: &[u8]) -> bool {
        self.try_restore(bytes).is_some()
    }

    fn try_restore(&self, bytes: &[u8]) -> Option<()> {
        let mut pos = 0;
        let upper = get_u64(bytes, &mut pos)?;
        let (nodes, read) = Membership::decode(&bytes[pos..])?;
        pos += read;
        let string = |pos: &mut usize| String::from_utf8(get_bytes(bytes, pos)?.to_vec()).ok();

        let version = get_u64(bytes, &mut pos)?;
        let next_table_id = get_u32(bytes, &mut pos)?;
        let mut catalog = Vec::new();
        for _ in 0..get_u32(bytes, &mut pos)? {
            let name = string(&mut pos)?;
            let regime = regime_of(*bytes.get(pos)?)?;
            pos += 1;
            catalog.push(Table { id: get_u32(bytes, &mut pos)?, name, regime });
        }
        let mut members = BTreeMap::new();
        for _ in 0..get_u32(bytes, &mut pos)? {
            let region = get_u64(bytes, &mut pos)?;
            let voters = get_ids(bytes, &mut pos)?;
            members.insert(region, RegionMembers { voters, index: get_u64(bytes, &mut pos)? });
        }
        let mut stores = BTreeMap::new();
        if bytes[pos..].starts_with(STORES_TAG) {
            pos += STORES_TAG.len();
            for _ in 0..get_u32(bytes, &mut pos)? {
                stores.insert(get_u64(bytes, &mut pos)?, string(&mut pos)?);
            }
        }
        if !self.regions.decode_from(&bytes[pos..]) {
            return None;
        }

        self.members.install(nodes);
        *self.stores.lock().expect("stores poisoned") = stores;
        *self.catalog.lock().expect("catalog poisoned") = catalog;
        *self.region_members.lock().expect("members poisoned") = members;
        self.version.fetch_max(version, Ordering::SeqCst);
        self.next_table_id.fetch_max(next_table_id, Ordering::SeqCst);
        self.tso_upper.fetch_max(upper, Ordering::SeqCst);
        Some(())
    }

    pub fn route(&self, key: &[u8]) -> Option<PlacedRegion> {
        self.members.route(key)
    }

    /// The regions `node_id` votes for, should join, or still hosts after being removed, so that it
    /// learns to stop.
    pub fn assignment_for(&self, node_id: u64) -> Vec<ReplicaSet> {
        self.assignment()
            .into_iter()
            .filter(|rs| {
                rs.voters.contains(&node_id)
                    || rs.desired.contains(&node_id)
                    || self.members.hosts(node_id, rs.region.id)
            })
            .collect()
    }

    pub fn members(&self) -> &Membership {
        &self.members
    }
}

impl Default for PdFsm {
    fn default() -> Self {
        PdFsm::new()
    }
}

pub struct Ready {
    pub messages: Vec<Message>,
    pub committed: Vec<u64>,
    pub confirmed: Vec<u64>,
}

/// How far the log may run past the last snapshot.
const COMPACT_THRESHOLD: u64 = 64;

/// A [`RaftNode`] driving the shared [`PdFsm`]. The caller must route the messages from
/// [`ready`](Self::ready).
pub struct PdReplica<S: Storage = MemStorage> {
    node: RaftNode<S>,
    fsm: Arc<PdFsm>,
    /// The next timestamp this leader may hand out. Reset after each election win, once
    /// `pending_reset` has applied, so it is above everything an earlier leader issued.
    served: u64,
    was_leader: bool,
    /// Index of the no-op appended on winning an election, until it applies.
    pending_reset: Option<u64>,
}

impl PdReplica<MemStorage> {
    pub fn new(id: u64, voters: Vec<u64>) -> PdReplica<MemStorage> {
        PdReplica::with_storage(id, voters, MemStorage::new())
    }
}

impl<S: Storage> PdReplica<S> {
    pub fn with_storage(id: u64, voters: Vec<u64>, storage: S) -> PdReplica<S> {
        let node = RaftNode::new(Config::new(id, voters), storage);
        let fsm = Arc::new(PdFsm::new());
        let mut replica = PdReplica { node, fsm, served: 0, was_leader: false, pending_reset: None };
        replica.recover();
        replica
    }

    /// Seed the FSM from the stored snapshot. Later entries replay through [`ready`](Self::ready)
    /// once this node learns the commit index.
    fn recover(&mut self) {
        let Some(snap) = self.node.storage().snapshot() else { return };
        self.restore(&snap.data);
        self.served = self.fsm.tso_upper();
    }

    /// Panics if the snapshot is damaged: the log it replaced is gone, so continuing would serve a
    /// wrong catalog.
    fn restore(&self, data: &[u8]) {
        assert!(self.fsm.restore(data), "PD snapshot is damaged; restore this replica from another");
    }

    pub fn id(&self) -> u64 {
        self.node.id()
    }
    pub fn is_leader(&self) -> bool {
        self.node.is_leader()
    }
    /// Whether this node leads and has applied everything earlier leaders committed.
    pub fn is_ready_leader(&self) -> bool {
        self.node.is_leader() && self.pending_reset.is_none()
    }
    pub fn leader_id(&self) -> Option<u64> {
        self.node.leader_id()
    }
    pub fn current_term(&self) -> u64 {
        self.node.current_term()
    }
    pub fn fsm(&self) -> &Arc<PdFsm> {
        &self.fsm
    }

    pub fn tick(&mut self) {
        self.node.tick();
    }

    pub fn step(&mut self, m: Message) {
        self.node.step(m);
    }

    pub fn first_index(&self) -> u64 {
        self.node.first_index()
    }

    pub fn propose(&mut self, cmd: &PdCmd) -> Result<u64, ProposeError> {
        self.node.propose(cmd.encode())
    }

    /// Apply newly committed entries, and return outbound messages and the committed indices. Call
    /// after every [`tick`](Self::tick), [`step`](Self::step) and [`propose`](Self::propose).
    pub fn ready(&mut self) -> Ready {
        // Raft commits entries from earlier terms only through one of the current term.
        let leader_now = self.node.is_leader();
        if leader_now && !self.was_leader {
            self.pending_reset = self.node.propose(Vec::new()).ok();
        }
        if !leader_now {
            self.pending_reset = None; // lost the election race; a later win re-arms it
        }
        self.was_leader = leader_now;

        // Adopt a snapshot before applying anything above it.
        if let Some((_index, data)) = self.node.take_snapshot() {
            self.restore(&data);
            self.served = self.served.max(self.fsm.tso_upper());
        }

        let mut committed = Vec::new();
        for e in self.node.take_committed() {
            committed.push(e.index);
            if e.entry_type == EntryType::Normal && !e.data.is_empty() {
                self.fsm.apply(&e.data);
            }
            // Every earlier leader's reservation has now applied, so move the timestamp cursor
            // above them. A reservation of our own may follow in this batch, and must stay usable.
            if self.pending_reset == Some(e.index) {
                self.served = self.fsm.tso_upper();
                self.pending_reset = None;
            }
        }

        if self.node.last_applied() + 1 >= self.node.first_index() + COMPACT_THRESHOLD {
            self.node.compact(self.node.last_applied(), self.fsm.snapshot());
        }

        let confirmed = self.node.take_read_states().into_iter().map(|(ctx, _)| ctx).collect();
        Ready { messages: self.node.take_messages(), committed, confirmed }
    }

    /// Ask a majority whether this node still leads. [`ready`](Self::ready) reports `ctx` in
    /// `confirmed` once they agree.
    pub fn confirm_leadership(&mut self, ctx: u64) -> Result<(), ProposeError> {
        self.node.read_index(ctx)
    }

    /// Returns the first of `count` contiguous timestamps. `None` if this node cannot serve them
    /// yet: commit [`reserve_ts_cmd`](Self::reserve_ts_cmd) and retry.
    pub fn hand_out(&mut self, count: u64) -> Option<u64> {
        let count = count.max(1);
        if self.is_ready_leader() && self.served + count <= self.fsm.tso_upper() {
            let first = self.served;
            self.served += count;
            Some(first)
        } else {
            None
        }
    }

    pub fn reserve_ts_cmd(&self, count: u64) -> PdCmd {
        let need = self.served + count.max(1);
        PdCmd::ReserveTs { upper: need.max(self.fsm.tso_upper()) + RESERVE_WINDOW }
    }

    pub fn served(&self) -> u64 {
        self.served
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::region::table_key;
    use crate::Region;

    fn region(id: u64, start: &[u8], end: &[u8], epoch: u64) -> Region {
        Region { id, start: start.to_vec(), end: end.to_vec(), epoch }
    }

    fn elect<S: Storage>(r: &mut PdReplica<S>) {
        for _ in 0..40 {
            r.tick();
            let _ = r.ready();
            if r.is_leader() {
                return;
            }
        }
        panic!("single-node replica never became leader");
    }

    #[test]
    fn fsm_snapshot_round_trips_watermark_and_membership() {
        let a = PdFsm::new();
        a.apply(&PdCmd::ReserveTs { upper: 4242 }.encode());
        a.apply(
            &PdCmd::Heartbeat {
                node_id: 7,
                address: "http://n7".into(),
                regions: vec![region(1, b"", b"m", 3), region(2, b"m", b"", 3)]
                    .into_iter()
                    .map(ReplicaSet::bare)
                    .collect(),
                now: 1_000,
                store_id: String::new(),
            }
            .encode(),
        );

        let b = PdFsm::new();
        assert!(b.restore(&a.snapshot()));
        assert_eq!(b.tso_upper(), 4242);
        assert_eq!(b.members().list().len(), 2, "placement survives the snapshot");
        assert_eq!(b.route(b"z").map(|p| p.node_id), Some(7));
    }

    #[test]
    fn restore_never_regresses_the_watermark() {
        let fsm = PdFsm::new();
        fsm.apply(&PdCmd::ReserveTs { upper: 9_000 }.encode());

        let older = PdFsm::new();
        older.apply(&PdCmd::ReserveTs { upper: 100 }.encode());
        assert!(fsm.restore(&older.snapshot()));
        assert_eq!(fsm.tso_upper(), 9_000);
    }

    #[test]
    fn a_truncated_snapshot_is_rejected_rather_than_half_applied() {
        let fsm = PdFsm::new();
        fsm.apply(&PdCmd::ReserveTs { upper: 500 }.encode());
        assert!(!fsm.restore(&[]));
        assert!(!fsm.restore(&[0u8; 4]));
        assert_eq!(fsm.tso_upper(), 500, "a bad image leaves the state untouched");

        let other = PdFsm::new();
        heartbeat(&other, 1, vec![]);
        declare(&other, "orders", Regime::Cp);
        let image = other.snapshot();
        for cut in 0..image.len() {
            assert!(!fsm.restore(&image[..cut]), "cut at {cut}");
            assert!(fsm.node_addrs().is_empty() && fsm.table_id("orders").is_none(), "cut at {cut}");
        }
        assert!(fsm.restore(&image));
    }

    #[test]
    fn the_committed_watermark_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let issued;
        let reserved;
        {
            let storage = arcux_raft_wal::WalStorage::open(dir.path()).unwrap();
            let mut r = PdReplica::with_storage(1, vec![1], storage);
            elect(&mut r);
            let cmd = r.reserve_ts_cmd(10);
            r.propose(&cmd).unwrap();
            let _ = r.ready();
            reserved = r.fsm().tso_upper();
            issued = r.hand_out(5).expect("window reserved");
            assert!(reserved >= 10);
        }

        let storage = arcux_raft_wal::WalStorage::open(dir.path()).unwrap();
        let mut r = PdReplica::with_storage(1, vec![1], storage);
        elect(&mut r);
        assert_eq!(r.fsm().tso_upper(), reserved, "the reserved high-water survived");
        assert!(
            r.hand_out(1).map(|ts| ts >= issued + 5).unwrap_or(true),
            "a restarted leader never reissues a timestamp it already served"
        );
    }

    #[test]
    fn the_log_is_compacted_and_its_snapshot_carries_the_state() {
        let dir = tempfile::tempdir().unwrap();
        let reserved;
        {
            let storage = arcux_raft_wal::WalStorage::open(dir.path()).unwrap();
            let mut r = PdReplica::with_storage(1, vec![1], storage);
            elect(&mut r);

            let hb = PdCmd::Heartbeat {
                node_id: 7,
                address: "http://n7".into(),
                regions: vec![region(1, b"", b"", 1)]
                    .into_iter()
                    .map(ReplicaSet::bare)
                    .collect(),
                now: 1_000,
                store_id: String::new(),
            };
            r.propose(&hb).unwrap();
            let _ = r.ready();

            for _ in 0..(COMPACT_THRESHOLD + 8) {
                let cmd = r.reserve_ts_cmd(4);
                r.propose(&cmd).unwrap();
                let _ = r.ready();
            }
            reserved = r.fsm().tso_upper();
            assert!(r.first_index() > 1, "the log was compacted, not grown without bound");
        }

        let storage = arcux_raft_wal::WalStorage::open(dir.path()).unwrap();
        let mut r = PdReplica::with_storage(1, vec![1], storage);
        let from_snapshot = r.fsm().tso_upper();
        assert!(from_snapshot > 0, "the snapshot alone seeded the watermark");
        assert_eq!(r.fsm().route(b"k").map(|p| p.node_id), Some(7), "and the placement view");

        elect(&mut r);
        assert_eq!(r.fsm().tso_upper(), reserved, "snapshot plus tail restores the full state");
    }

    #[test]
    fn cmd_round_trips() {
        let cmds = vec![
            PdCmd::ReserveTs { upper: 1 << 40 },
            PdCmd::Mark((7, 9_000, Health::Lost)),
            PdCmd::Heartbeat {
                node_id: 7,
                address: "http://127.0.0.1:50051".into(),
                regions: vec![region(1, b"", b"m", 2), region(9, b"m", b"", 2)]
                    .into_iter()
                    .map(ReplicaSet::bare)
                    .collect(),
                now: 123_456,
                store_id: String::new(),
            },
            PdCmd::Heartbeat {
                node_id: 3,
                address: String::new(),
                regions: vec![],
                now: 0,
                store_id: String::new(),
            },
            PdCmd::Heartbeat {
                node_id: 4,
                address: "http://n4".into(),
                regions: vec![ReplicaSet {
                    region: region(2, b"a", b"z", 7),
                    regime: Regime::Ap,
                    voters: vec![4, 5, 6],
                    desired: Vec::new(),
                    voters_index: 12,
                }],
                now: 99,
                store_id: String::new(),
            },
        ];
        for c in cmds {
            assert_eq!(PdCmd::decode(&c.encode()), Some(c));
        }
        assert_eq!(PdCmd::decode(&[]), None);
        assert_eq!(PdCmd::decode(&[9, 9, 9]), None);
    }

    #[test]
    fn fsm_applies_reserve_and_heartbeat() {
        let fsm = PdFsm::new();
        fsm.apply(&PdCmd::ReserveTs { upper: 1000 }.encode());
        assert_eq!(fsm.tso_upper(), 1000);
        fsm.apply(&PdCmd::ReserveTs { upper: 500 }.encode());
        assert_eq!(fsm.tso_upper(), 1000);

        fsm.apply(
            &PdCmd::Heartbeat {
                node_id: 7,
                address: "http://a".into(),
                regions: vec![region(1, b"", b"", 1)]
                    .into_iter()
                    .map(ReplicaSet::bare)
                    .collect(),
                now: 100,
                store_id: String::new(),
            }
            .encode(),
        );
        let p = fsm.route(b"anything").unwrap();
        assert_eq!((p.node_id, p.address.as_str()), (7, "http://a"));
    }

    fn declare(fsm: &PdFsm, name: &str, regime: Regime) {
        fsm.apply(&PdCmd::DeclareTable { name: name.to_string(), regime }.encode());
    }

    #[test]
    fn the_default_table_exists_before_anything_is_declared() {
        let fsm = PdFsm::new();
        assert_eq!(fsm.table_id(DEFAULT_TABLE_NAME), Some(DEFAULT_TABLE_ID));
        assert_eq!(fsm.table_id(""), Some(DEFAULT_TABLE_ID));
        assert_eq!(fsm.catalog().len(), 1);
        assert_eq!(fsm.catalog_version(), 1);
    }

    #[test]
    fn ids_are_allocated_in_order_and_never_reuse_the_default() {
        let fsm = PdFsm::new();
        declare(&fsm, "orders", Regime::Cp);
        declare(&fsm, "clicks", Regime::Ap);
        assert_eq!(fsm.table_id("orders"), Some(1));
        assert_eq!(fsm.table_id("clicks"), Some(2));
        assert_eq!(fsm.next_table_id(), 3);
        assert_eq!(fsm.regime_for(&table_key(2, b"post7")), Regime::Ap);
        assert_eq!(fsm.regime_for(&table_key(1, b"o1")), Regime::Cp);
        assert_eq!(fsm.regime_for(&table_key(9, b"k")), Regime::Cp);
    }

    #[test]
    fn declaring_a_table_splits_exactly_one_region_and_leaves_no_gap() {
        let fsm = PdFsm::new();
        declare(&fsm, "orders", Regime::Cp);
        declare(&fsm, "clicks", Regime::Ap);

        let regions = fsm.regions.list();
        assert_eq!(regions.len(), 3, "default + 2 tables, and no untabled gap regions");
        assert!(regions[0].start.is_empty(), "the default region starts at the keyspace start");
        assert!(regions[2].end.is_empty(), "the newest table runs to +inf");
        for w in regions.windows(2) {
            assert_eq!(w[0].end, w[1].start, "contiguous: a gap could only appear here");
        }
        assert_eq!(regions[1].start, table_prefix(1).to_vec());
        assert_eq!(regions[2].start, table_prefix(2).to_vec());
    }

    #[test]
    fn re_applying_a_declaration_does_not_burn_an_id() {
        // If a replay consumed an id, replicas would disagree about every later table.
        let fsm = PdFsm::new();
        let entry = PdCmd::DeclareTable { name: "orders".into(), regime: Regime::Cp }.encode();
        fsm.apply(&entry);
        fsm.apply(&entry);
        fsm.apply(&entry);

        assert_eq!(fsm.table_id("orders"), Some(1));
        assert_eq!(fsm.next_table_id(), 2, "the replays allocated nothing");
        assert_eq!(fsm.regions.list().len(), 2, "and carved nothing");
    }

    #[test]
    fn the_default_table_is_never_re_declarable() {
        let fsm = PdFsm::new();
        declare(&fsm, DEFAULT_TABLE_NAME, Regime::Ap);
        declare(&fsm, "", Regime::Ap);
        assert_eq!(fsm.catalog().len(), 1);
        assert_eq!(fsm.regime_for(&table_key(DEFAULT_TABLE_ID, b"k")), Regime::Cp);
        assert_eq!(fsm.next_table_id(), 1, "neither burned an id");
    }

    #[test]
    fn restore_never_regresses_the_allocator() {
        let a = PdFsm::new();
        declare(&a, "orders", Regime::Cp);
        declare(&a, "clicks", Regime::Ap);
        let image = a.snapshot();

        let b = PdFsm::new();
        for name in ["a", "b", "c", "d"] {
            declare(&b, name, Regime::Cp);
        }
        assert_eq!(b.next_table_id(), 5);
        assert!(b.restore(&image));
        assert_eq!(b.next_table_id(), 5, "fetch_max, like the TSO watermark");

        let c = PdFsm::new();
        assert!(c.restore(&image));
        assert_eq!(c.table_id("orders"), Some(1));
        assert_eq!(c.table_id("clicks"), Some(2));
        assert_eq!(c.next_table_id(), 3);
        assert_eq!(c.regime_for(&table_key(2, b"k")), Regime::Ap, "regimes survive the snapshot");
    }

    #[test]
    fn single_node_commits_and_serves_timestamps() {
        let mut r = PdReplica::new(1, vec![1]);
        for _ in 0..40 {
            r.tick();
            let _ = r.ready();
            if r.is_leader() {
                break;
            }
        }
        assert!(r.is_leader());

        assert_eq!(r.hand_out(1), None);
        let cmd = r.reserve_ts_cmd(10);
        r.propose(&cmd).unwrap();
        let _ = r.ready(); // single-node group commits immediately
        assert!(r.fsm().tso_upper() >= 10);

        let first = r.hand_out(5).expect("window reserved");
        let next = r.hand_out(5).unwrap();
        assert_eq!(next, first + 5, "contiguous, strictly increasing");
        assert!(next + 5 <= r.fsm().tso_upper());
    }

    fn heartbeat(fsm: &PdFsm, node: u64, led: Vec<(u64, Vec<u64>, u64)>) {
        let regions = led
            .into_iter()
            .map(|(id, voters, voters_index)| {
                let region = fsm.regions.list().into_iter().find(|r| r.id == id).expect("region");
                ReplicaSet { voters, voters_index, ..ReplicaSet::bare(region) }
            })
            .collect();
        fsm.apply(
            &PdCmd::Heartbeat {
                node_id: node,
                address: format!("http://n{node}"),
                regions,
                now: 1,
                store_id: String::new(),
            }
            .encode(),
        );
    }

    fn heartbeat_from(fsm: &PdFsm, node: u64, store: &str) {
        fsm.apply(
            &PdCmd::Heartbeat {
                node_id: node,
                address: format!("http://n{node}"),
                regions: vec![],
                now: 1,
                store_id: store.to_string(),
            }
            .encode(),
        );
    }

    fn default_region(fsm: &PdFsm) -> ReplicaSet {
        fsm.assignment().into_iter().next().expect("the default region")
    }

    #[test]
    fn the_first_node_founds_a_region_alone() {
        let fsm = PdFsm::new();
        heartbeat(&fsm, 1, vec![]);
        let r = default_region(&fsm);
        assert_eq!(r.voters, vec![1], "the bootstrap: founded by the only live node");
        assert_eq!(r.desired, vec![1]);
    }

    #[test]
    fn later_nodes_are_desired_not_members() {
        // A later node must join by membership change: as a founding voter it would allow split
        // brain.
        let fsm = PdFsm::new();
        heartbeat(&fsm, 1, vec![]);
        heartbeat(&fsm, 2, vec![]);
        heartbeat(&fsm, 3, vec![]);
        let r = default_region(&fsm);
        assert_eq!(r.voters, vec![1], "members are fixed at founding");
        assert_eq!(r.desired, vec![1, 2, 3], "and grown toward the live nodes");
        assert_eq!(fsm.assignment_for(3).len(), 1);
    }

    #[test]
    fn desired_is_capped_at_the_replication_target() {
        let fsm = PdFsm::new();
        fsm.set_replicas(2);
        for node in 1..=4 {
            heartbeat(&fsm, node, vec![]);
        }
        assert_eq!(default_region(&fsm).desired, vec![1, 2]);
        assert!(fsm.assignment_for(4).is_empty(), "a node beyond the target is given nothing");
    }

    #[test]
    fn a_leader_report_that_grows_the_group_is_adopted_and_bumps_the_version() {
        let fsm = PdFsm::new();
        heartbeat(&fsm, 1, vec![]);
        heartbeat(&fsm, 2, vec![]);
        let before = fsm.catalog_version();
        let id = default_region(&fsm).region.id;

        heartbeat(&fsm, 1, vec![(id, vec![1, 2], 5)]);
        assert_eq!(default_region(&fsm).voters, vec![1, 2]);
        assert!(fsm.catalog_version() > before, "nodes re-reconcile on a membership change");
    }

    #[test]
    fn a_stale_or_uncommitted_report_is_ignored() {
        let fsm = PdFsm::new();
        for node in 1..=3 {
            heartbeat(&fsm, node, vec![]);
        }
        let id = default_region(&fsm).region.id;
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3], 9)]);
        let version = fsm.catalog_version();

        // Node 2 led before node 1 did, and has not heard that it was deposed.
        heartbeat(&fsm, 2, vec![(id, vec![1, 2], 8)]);
        // Index 0: the change is not committed yet, so it may still be undone.
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3, 4], 0)]);
        heartbeat(&fsm, 4, vec![(id, vec![1, 2], 10)]);
        assert_eq!(default_region(&fsm).voters, vec![1, 2, 3]);

        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3], 20)]);
        assert_eq!(default_region(&fsm).voters_index, 20);
        assert_eq!(fsm.catalog_version(), version + 1, "only node 4 registering changed anything");
    }

    fn mark(fsm: &PdFsm, node: u64, health: Health) {
        let (.., last_seen, _) = fsm.members().heard().into_iter().find(|h| h.0 == node).unwrap();
        fsm.apply(&PdCmd::Mark((node, last_seen, health)).encode());
    }

    #[test]
    fn a_lost_voter_is_replaced_once_a_spare_exists() {
        let fsm = PdFsm::new();
        for node in 1..=3 {
            heartbeat(&fsm, node, vec![]);
        }
        let id = default_region(&fsm).region.id;
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3], 9)]);
        mark(&fsm, 3, Health::Lost);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 3], "no spare: keep it");

        let before = fsm.catalog_version();
        heartbeat(&fsm, 4, vec![]);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 4]);
        assert!(fsm.catalog_version() > before, "the leader must hear of it");
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3, 4], 12)]);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 4]);
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 4], 13)]);
        assert_eq!(default_region(&fsm).voters, vec![1, 2, 4]);

        heartbeat(&fsm, 3, vec![(id, vec![], 0)]);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 4]);
        assert_eq!(fsm.assignment_for(3).len(), 1);
        heartbeat(&fsm, 3, vec![]);
        assert!(fsm.assignment_for(3).is_empty());
    }

    #[test]
    fn a_node_that_is_only_down_is_not_replaced() {
        let fsm = PdFsm::new();
        for node in 1..=4 {
            heartbeat(&fsm, node, vec![]);
        }
        let id = default_region(&fsm).region.id;
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3], 9)]);
        mark(&fsm, 3, Health::Down);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 3], "it may just be restarting");
        mark(&fsm, 4, Health::Down);
        mark(&fsm, 3, Health::Lost);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 3]);
    }

    /// The lost node of an AP region may hold writes that reached nobody else, so it stays a member.
    #[test]
    fn a_lost_ap_replica_gets_a_stand_in_and_may_return() {
        let fsm = PdFsm::new();
        for node in 1..=4 {
            heartbeat(&fsm, node, vec![]);
        }
        declare(&fsm, "likes", Regime::Ap);
        let likes = || fsm.assignment().pop().unwrap();
        assert_eq!(likes().desired, vec![1, 2, 3]);

        mark(&fsm, 3, Health::Lost);
        assert_eq!(likes().desired, vec![1, 2, 4], "reads no longer wait for node 3");
        heartbeat(&fsm, 3, vec![]);
        assert_eq!(likes().desired, vec![1, 2, 3, 4]);
    }

    #[test]
    fn a_table_created_on_a_formed_cluster_starts_fully_replicated() {
        let fsm = PdFsm::new();
        for node in 1..=3 {
            heartbeat(&fsm, node, vec![]);
        }
        declare(&fsm, "orders", Regime::Cp);
        let orders = fsm
            .assignment()
            .into_iter()
            .find(|rs| rs.region.start == table_prefix(1).to_vec())
            .expect("orders region");
        assert_eq!(orders.voters, vec![1, 2, 3], "founded by every live node, no growing needed");
    }

    #[test]
    fn a_table_declared_before_any_node_is_founded_when_one_registers() {
        let fsm = PdFsm::new();
        declare(&fsm, "orders", Regime::Cp);
        assert!(fsm.assignment().iter().all(|rs| rs.voters.is_empty()), "no node to found it yet");
        heartbeat(&fsm, 1, vec![]);
        assert!(fsm.assignment().iter().all(|rs| rs.voters == vec![1]));
    }

    #[test]
    fn region_members_survive_a_snapshot() {
        let a = PdFsm::new();
        heartbeat(&a, 1, vec![]);
        heartbeat(&a, 2, vec![]);
        let id = default_region(&a).region.id;
        heartbeat(&a, 1, vec![(id, vec![1, 2], 6)]);

        let b = PdFsm::new();
        assert!(b.restore(&a.snapshot()));
        assert_eq!(default_region(&b).voters_index, 6, "or an older report could undo it");
        assert_eq!(default_region(&b).voters, vec![1, 2], "members are not rebuilt by heartbeats");
    }

    #[test]
    fn a_node_id_is_bound_to_the_first_store_that_claims_it() {
        let fsm = PdFsm::new();
        heartbeat_from(&fsm, 2, "store-a");
        assert_eq!(fsm.store_conflict(2, "store-a"), None, "its own store is fine");
        assert_eq!(
            fsm.store_conflict(2, "store-b"),
            Some("store-a".to_string()),
            "a second directory claiming node 2 is a conflict"
        );
        heartbeat_from(&fsm, 2, "store-b");
        assert_eq!(fsm.store_conflict(2, "store-a"), None, "the first store still owns the id");
        assert_eq!(fsm.store_conflict(2, ""), None);
        assert_eq!(fsm.store_conflict(9, "store-x"), None, "an unbound id is free");
    }

    #[test]
    fn store_bindings_survive_a_snapshot() {
        let a = PdFsm::new();
        heartbeat_from(&a, 1, "store-1");
        heartbeat_from(&a, 2, "store-2");
        let b = PdFsm::new();
        assert!(b.restore(&a.snapshot()));
        assert_eq!(b.store_conflict(2, "impostor"), Some("store-2".to_string()));
        assert_eq!(b.store_conflict(1, "store-1"), None);
    }

    /// Older snapshots have the region table where the tag now sits, and must still be readable.
    #[test]
    fn a_snapshot_from_before_store_bindings_still_restores() {
        let a = PdFsm::new();
        heartbeat(&a, 1, vec![]);
        declare(&a, "orders", Regime::Cp);
        let mut old = a.snapshot();
        let at = old.windows(STORES_TAG.len()).position(|w| w == STORES_TAG).expect("tag present");
        old.drain(at..at + STORES_TAG.len() + 4);

        let b = PdFsm::new();
        assert!(b.restore(&old), "the older layout restores");
        assert_eq!(b.table_id("orders"), a.table_id("orders"), "and loses nothing it had");
        assert_eq!(b.store_conflict(1, "anything"), None, "no bindings, so no false conflicts");
    }

    #[test]
    fn a_heartbeat_encoded_without_a_store_id_still_decodes() {
        let cmd = PdCmd::Heartbeat {
            node_id: 3,
            address: "http://n3".into(),
            regions: vec![],
            now: 5,
            store_id: String::new(),
        };
        let mut old = cmd.encode();
        old.truncate(old.len() - 4); // drop the trailing store id's length prefix
        assert_eq!(PdCmd::decode(&old), Some(cmd), "decodes with an empty store id");
    }

    /// Replicas that disagreed on who is live could found the same region twice.
    #[test]
    fn only_a_committed_mark_takes_a_node_out_of_new_regions() {
        let (a, b) = (PdFsm::new(), PdFsm::new());
        for fsm in [&a, &b] {
            heartbeat(fsm, 1, vec![]);
            heartbeat(fsm, 2, vec![]);
            mark(fsm, 2, Health::Down);
            declare(fsm, "orders", Regime::Cp);
        }
        let voters = |fsm: &PdFsm| fsm.assignment().last().unwrap().voters.clone();
        assert_eq!(voters(&a), vec![1], "node 2 is silent");
        assert_eq!(voters(&a), voters(&b));
    }

    #[test]
    fn a_conflicting_store_cannot_take_over_the_address() {
        let fsm = PdFsm::new();
        let claim = |address: &str, store: &str| {
            let cmd = PdCmd::Heartbeat {
                node_id: 2,
                address: address.into(),
                regions: vec![],
                now: 1,
                store_id: store.into(),
            };
            fsm.apply(&cmd.encode());
        };
        claim("http://real", "store-a");
        claim("http://impostor", "store-b");
        assert_eq!(fsm.node_addrs(), vec![(2, "http://real".to_string())]);
    }
}

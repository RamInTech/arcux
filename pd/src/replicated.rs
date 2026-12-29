//! PD-on-Raft: PD's authoritative state as a replicated state machine.
//!
//! A PD group can lose its leader and resume from the committed state. The replicated state is:
//!
//! * the TSO high-water ([`PdCmd::ReserveTs`]). The leader raises it through Raft before handing
//!   out any timestamp below it, and a new leader resumes from it, so no timestamp is reissued.
//! * node placement ([`PdCmd::Heartbeat`]), so every replica shares one routing view.
//! * the table catalog and region table ([`PdCmd::DeclareTable`]).
//!
//! The command codec ([`PdCmd`]), state machine ([`PdFsm`]) and driver ([`PdReplica`]) are
//! transport-free. [`crate::raft_group`] runs them over gRPC.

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

/// How far past the current need a `ReserveTs` raises the high-water. Larger means fewer Raft
/// round-trips, but more timestamps skipped on a failover.
const RESERVE_WINDOW: u64 = 1 << 16;

/// Marks the snapshot's node-store section. An older snapshot has the region table's `next_id`
/// here, which cannot realistically equal this ASCII value.
const STORES_TAG: &[u8; 8] = b"arcuxSTR";

/// How many voters PD grows each region to unless `--replicas` says otherwise.
pub const DEFAULT_REPLICAS: usize = 3;

/// A command in PD's replicated log. Every replica applies the same sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PdCmd {
    /// Raise the TSO high-water to `upper`. The leader commits this before serving any timestamp
    /// `< upper`, so the high-water bounds every timestamp handed out.
    ReserveTs { upper: u64 },
    /// Declare a table: allocate its id, carve its range out of the region table and bump the
    /// catalog version. A name that already exists is a no-op.
    DeclareTable { name: String, regime: Regime },
    /// Record a data node's heartbeat: its `address`, the `regions` it reports, and the leader's
    /// wall clock `now` in ms, which tells this heartbeat from the last.
    Heartbeat {
        node_id: u64,
        address: String,
        regions: Vec<ReplicaSet>,
        now: u64,
        /// The data directory's store id ([`crate::format::claim_identity`]), or empty if the node
        /// sent none. The first one seen for a node id is bound to it for good.
        store_id: String,
    },
    /// Lower a node's health ([`Membership::mark`]). It decides who founds a region and who is
    /// replaced, so every replica must agree on it.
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

    /// Inverse of [`encode`](Self::encode); `None` on a malformed payload.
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

/// A region's Raft voters, as PD last learned them.
#[derive(Clone, Default)]
struct RegionMembers {
    voters: Vec<u64>,
    /// The region's log index `voters` is committed as of; 0 at founding.
    index: u64,
}

/// PD's replicated state machine. Every method takes `&self`, so gRPC handlers can read it while
/// the driver applies committed entries through the same `Arc`.
pub struct PdFsm {
    members: Membership,
    /// The committed TSO high-water: an exclusive bound on timestamps handed out. Never decreases.
    tso_upper: AtomicU64,
    /// The authoritative region table. It is in memory and deterministic, so every replica carves
    /// identical regions with identical ids.
    regions: RegionRegistry,
    /// Declared tables, in declaration order. A region's regime is derived from this through the
    /// table id in its start key, and is not stored per region.
    catalog: Mutex<Vec<Table>>,
    /// The next table id to hand out. Bumped only inside [`PdFsm::apply`]: log order makes every
    /// replica allocate the same ids, and a re-proposed declaration cannot take two.
    next_table_id: AtomicU32,
    /// The catalog version, bumped on every new table and every change to the nodes or voters.
    /// Nodes ignore an assignment whose version they have already applied.
    version: AtomicU64,
    /// Each region's actual Raft voters, by region id.
    ///
    /// Set in `apply` when the region is founded, and after that only from its leader's reports. It
    /// must not be recomputed from the live nodes: nodes reconciling at different times could then
    /// found the same region with different voters.
    ///
    /// An AP region has no leader to report. PD adds replicas to it here, and never removes one: a
    /// lost node may hold writes that no other node has.
    region_members: Mutex<BTreeMap<u64, RegionMembers>>,
    /// The store each node id was first heard from. Bound once in `apply` and never rebound, so a
    /// second process or a reused disk cannot vote as that node.
    stores: Mutex<BTreeMap<u64, String>>,
    /// The voter count each region is grown to. This is configuration, not replicated state, so
    /// every PD replica must be started with the same value.
    replicas: AtomicUsize,
}

impl PdFsm {
    pub fn new() -> PdFsm {
        PdFsm {
            members: Membership::new(),
            tso_upper: AtomicU64::new(0),
            // One whole-keyspace region, which matches a fresh node and gives `split` something to
            // carve from.
            regions: RegionRegistry::in_memory(),
            // `default` always exists and owns the region above, so an omitted table name resolves
            // even before any declaration.
            catalog: Mutex::new(vec![Table {
                id: DEFAULT_TABLE_ID,
                name: DEFAULT_TABLE_NAME.to_string(),
                regime: Regime::Cp,
            }]),
            next_table_id: AtomicU32::new(DEFAULT_TABLE_ID + 1),
            // Not 0: a node reads version 0 as "PD holds no catalog, nothing to adopt".
            version: AtomicU64::new(1),
            region_members: Mutex::new(BTreeMap::new()),
            stores: Mutex::new(BTreeMap::new()),
            replicas: AtomicUsize::new(DEFAULT_REPLICAS),
        }
    }

    /// Set the replication target. Values below 1 become 1.
    pub fn set_replicas(&self, n: usize) {
        self.replicas.store(n.max(1), Ordering::SeqCst);
    }

    /// The replication target. Sent with an assignment, because `desired` alone cannot tell a
    /// complete one-node cluster from the first node of three.
    pub fn replicas(&self) -> usize {
        self.replicas.load(Ordering::SeqCst)
    }

    /// Apply one committed command. A malformed or empty payload, such as an election no-op, is
    /// ignored.
    pub fn apply(&self, bytes: &[u8]) {
        let Some(cmd) = PdCmd::decode(bytes) else { return };
        match cmd {
            // `fetch_max` keeps the high-water monotonic if entries are re-applied after a restart.
            PdCmd::ReserveTs { upper } => {
                self.tso_upper.fetch_max(upper, Ordering::SeqCst);
            }
            PdCmd::Heartbeat { node_id, address, regions, now, store_id } => {
                // The service refuses a conflicting store before proposing. One that raced in must not
                // take over the node's address either.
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
                // Found the new region with the live nodes, so a table created on a formed cluster
                // starts fully replicated.
                self.found_and_grow_regions();
            }
        }
    }

    /// Run `change`, and bump the catalog version if it altered what nodes are told, so that they
    /// pick it up.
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

    /// Give every region with no members its founding voters: the first `replicas` live nodes in
    /// node-id order. Give each AP region that is short of `replicas` more live nodes.
    ///
    /// On a fresh cluster the first node to register founds `default` alone, and the region grows
    /// as more nodes join.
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

    /// Adopt the committed voters a node reports for the CP regions it leads.
    ///
    /// A deposed leader may still report an old set. The log index orders the reports: what is
    /// committed as of an index never changes, so the highest index is the newest.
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

    /// The regions `node_id` is a voter of.
    fn member_of(&self, node_id: u64) -> Vec<u64> {
        let members = self.region_members.lock().expect("members poisoned");
        members.iter().filter(|(_, m)| m.voters.contains(&node_id)).map(|(id, _)| *id).collect()
    }

    /// The replicas PD wants for a region.
    ///
    /// CP: its members that are not lost, plus live nodes in id order until there are `replicas`.
    /// A lost member is dropped only if there is a live node to take its place, since without one
    /// removing it gains nothing.
    ///
    /// AP: its members that are not lost, because waiting for a lost one slows every read. If it
    /// returns it is a replica again, and hands over any writes only it has.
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

    /// Allocate a table id and carve its range out of the region table.
    ///
    /// Ids are handed out in order, so the new range lies in the last region, above every id issued
    /// so far, and holds no keys yet. One split at `be32(id)` is enough and leaves no gaps:
    ///
    /// ```text
    /// ["", be32(1))  [be32(1), be32(2))  …  [be32(n), be32(n+1))  [be32(n+1), +inf)
    ///  default        table 1                table n               the new table
    /// ```
    fn declare_table(&self, name: String, regime: Regime) {
        if name.is_empty() || name == DEFAULT_TABLE_NAME {
            return; // both name the built-in default table, which is never re-declarable
        }
        let id = {
            let mut catalog = self.catalog.lock().expect("catalog poisoned");
            // Check the name before allocating, so re-applying an entry cannot consume an id and
            // make replicas disagree about later tables.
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
    /// the wrong data directory. `None` if they match, the id is unbound, or `store_id` is empty.
    pub fn store_conflict(&self, node_id: u64, store_id: &str) -> Option<String> {
        if store_id.is_empty() {
            return None;
        }
        let stores = self.stores.lock().expect("stores poisoned");
        stores.get(&node_id).filter(|bound| bound.as_str() != store_id).cloned()
    }

    /// The catalog version. It only grows, on every new table and every node or voter change.
    pub fn catalog_version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// The region table with each region's regime, actual voters and desired voters. Nodes
    /// reconcile against this.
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

    /// A key's regime, from the table id in its prefix. An id with no catalog entry is `Cp`, the
    /// stronger guarantee.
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

    /// All tables, sorted by name. Always includes `default`.
    pub fn catalog(&self) -> Vec<Table> {
        let mut out = self.catalog.lock().expect("catalog poisoned").clone();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// The id of table `name`, if declared. An empty name means `default`.
    pub fn table_id(&self, name: &str) -> Option<TableId> {
        let name = if name.is_empty() { DEFAULT_TABLE_NAME } else { name };
        self.catalog.lock().expect("catalog poisoned").iter().find(|t| t.name == name).map(|t| t.id)
    }

    /// The next id this PD would hand out.
    pub fn next_table_id(&self) -> TableId {
        self.next_table_id.load(Ordering::SeqCst)
    }

    /// The committed TSO high-water: every timestamp handed out so far is below it.
    pub fn tso_upper(&self) -> u64 {
        self.tso_upper.load(Ordering::SeqCst)
    }

    /// Every known node and its address, sent with an assignment so a node can reach its peers.
    pub fn node_addrs(&self) -> Vec<(u64, String)> {
        self.members.node_addrs()
    }

    /// Serialize the applied state for a Raft snapshot.
    ///
    /// `tso_upper` must be exact: losing it would let a new leader reissue timestamps and break
    /// snapshot isolation. The catalog, region table, version and voters must be here too, because
    /// heartbeats do not rebuild them.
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
        // Tagged, so `restore` can also read older snapshots that lack this section.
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

    /// Replace this replica's state with a snapshot's. The TSO high-water, table-id allocator and
    /// version use `fetch_max`, so an older snapshot cannot move them back.
    ///
    /// Returns `false` on a malformed image, which changes nothing.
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
        // The last part to parse. It replaces the region table only if it is whole.
        if !self.regions.decode_from(&bytes[pos..]) {
            return None;
        }

        self.members.install(nodes);
        *self.stores.lock().expect("stores poisoned") = stores;
        *self.catalog.lock().expect("catalog poisoned") = catalog;
        *self.region_members.lock().expect("members poisoned") = members;
        self.version.fetch_max(version, Ordering::SeqCst);
        // An allocator that moved back would reissue ids already in use.
        self.next_table_id.fetch_max(next_table_id, Ordering::SeqCst);
        self.tso_upper.fetch_max(upper, Ordering::SeqCst);
        Some(())
    }

    /// Route a key to its owning region and node.
    pub fn route(&self, key: &[u8]) -> Option<PlacedRegion> {
        self.members.route(key)
    }

    /// The regions that concern `node_id`: those it votes for, those PD wants it to join, and those
    /// it still hosts after being removed, so that it learns to stop.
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

    /// The node registry, for the failure detector.
    pub fn members(&self) -> &Membership {
        &self.members
    }
}

impl Default for PdFsm {
    fn default() -> Self {
        PdFsm::new()
    }
}

/// The output of [`PdReplica::ready`].
pub struct Ready {
    pub messages: Vec<Message>,
    /// Log indices that just committed, so a driver can wake the proposals parked on them.
    pub committed: Vec<u64>,
    /// The [`PdReplica::confirm_leadership`] calls that just succeeded.
    pub confirmed: Vec<u64>,
}

/// How far the log may run past the last snapshot before compaction. PD's state is small, so
/// snapshots are cheap.
const COMPACT_THRESHOLD: u64 = 64;

/// One PD replica: a [`RaftNode`] driving the shared [`PdFsm`]. The caller [`tick`](Self::tick)s,
/// [`step`](Self::step)s and routes the messages from [`ready`](Self::ready). Tests use in-memory
/// [`Storage`], a real node a durable log.
pub struct PdReplica<S: Storage = MemStorage> {
    node: RaftNode<S>,
    fsm: Arc<PdFsm>,
    /// The next timestamp this leader may hand out. Reset to the committed high-water after each
    /// election win, once `pending_reset` has applied. That puts it above everything an earlier
    /// leader issued.
    served: u64,
    was_leader: bool,
    /// Index of the no-op appended on winning an election. While set, this term's entries have not
    /// applied and the `served` reset is still pending.
    pending_reset: Option<u64>,
}

impl PdReplica<MemStorage> {
    /// An in-memory replica of the `voters` group, for tests. A real node needs
    /// [`with_storage`](PdReplica::with_storage) to survive a restart.
    pub fn new(id: u64, voters: Vec<u64>) -> PdReplica<MemStorage> {
        PdReplica::with_storage(id, voters, MemStorage::new())
    }
}

impl<S: Storage> PdReplica<S> {
    /// A replica backed by `storage`. A durable one is needed to keep the TSO high-water and the
    /// catalog across a full-cluster restart, since heartbeats do not rebuild them.
    pub fn with_storage(id: u64, voters: Vec<u64>, storage: S) -> PdReplica<S> {
        let node = RaftNode::new(Config::new(id, voters), storage);
        let fsm = Arc::new(PdFsm::new());
        let mut replica = PdReplica { node, fsm, served: 0, was_leader: false, pending_reset: None };
        replica.recover();
        replica
    }

    /// Seed the FSM from the stored snapshot, whose entries were compacted away and will never be
    /// delivered again. Log entries above it replay through [`ready`](Self::ready) once this node
    /// learns the commit index, which starts at 0 after a restart.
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
    /// Whether this node leads and has applied everything earlier leaders committed. Until then its
    /// placement and catalog may be out of date.
    pub fn is_ready_leader(&self) -> bool {
        self.node.is_leader() && self.pending_reset.is_none()
    }
    pub fn leader_id(&self) -> Option<u64> {
        self.node.leader_id()
    }
    pub fn current_term(&self) -> u64 {
        self.node.current_term()
    }
    /// The shared state machine. Clone the `Arc` to read it from gRPC handlers.
    pub fn fsm(&self) -> &Arc<PdFsm> {
        &self.fsm
    }

    /// Advance the logical clock, which drives elections and heartbeats. Call
    /// [`ready`](Self::ready) afterwards.
    pub fn tick(&mut self) {
        self.node.tick();
    }

    /// Feed in one inbound Raft message. Call [`ready`](Self::ready) afterwards.
    pub fn step(&mut self, m: Message) {
        self.node.step(m);
    }

    /// The first index the log still holds. It passes 1 once this replica has compacted.
    pub fn first_index(&self) -> u64 {
        self.node.first_index()
    }

    /// Propose a command. The returned index commits once a majority persists it. Errors with
    /// `NotLeader` if this node is not the leader.
    pub fn propose(&mut self, cmd: &PdCmd) -> Result<u64, ProposeError> {
        self.node.propose(cmd.encode())
    }

    /// Apply newly committed entries to the [`PdFsm`], and return outbound messages and the
    /// committed indices. Call after every [`tick`](Self::tick), [`step`](Self::step) and
    /// [`propose`](Self::propose).
    pub fn ready(&mut self) -> Ready {
        // On winning an election, append a no-op. Raft commits entries from earlier terms only
        // through an entry of the current term.
        let leader_now = self.node.is_leader();
        if leader_now && !self.was_leader {
            self.pending_reset = self.node.propose(Vec::new()).ok();
        }
        if !leader_now {
            self.pending_reset = None; // lost the election race; a later win re-arms it
        }
        self.was_leader = leader_now;

        // A snapshot from the leader replaces this replica's log, so adopt it before applying
        // anything above it.
        if let Some((_index, data)) = self.node.take_snapshot() {
            self.restore(&data);
            self.served = self.served.max(self.fsm.tso_upper());
        }

        let mut committed = Vec::new();
        for e in self.node.take_committed() {
            committed.push(e.index);
            // Skip the election no-op and config changes, which the Raft core already handled.
            if e.entry_type == EntryType::Normal && !e.data.is_empty() {
                self.fsm.apply(&e.data);
            }
            // At the no-op, every earlier leader's reservation has applied, so move the timestamp
            // cursor above them all. A reservation of our own may follow in this same batch, and
            // must stay usable.
            if self.pending_reset == Some(e.index) {
                self.served = self.fsm.tso_upper();
                self.pending_reset = None;
            }
        }

        // Compact, so a durable log cannot grow forever and slow down restarts.
        if self.node.last_applied() + 1 >= self.node.first_index() + COMPACT_THRESHOLD {
            self.node.compact(self.node.last_applied(), self.fsm.snapshot());
        }

        let confirmed = self.node.take_read_states().into_iter().map(|(ctx, _)| ctx).collect();
        Ready { messages: self.node.take_messages(), committed, confirmed }
    }

    /// Ask a majority whether this node still leads. [`ready`](Self::ready) reports `ctx` in
    /// `confirmed` once they agree. A lost leadership drops the call.
    pub fn confirm_leadership(&mut self, ctx: u64) -> Result<(), ProposeError> {
        self.node.read_index(ctx)
    }

    /// Hand out `count` contiguous timestamps and return the first. `None` if this node is not the
    /// leader, its cursor is not reset yet, or the window is exhausted. Commit
    /// [`reserve_ts_cmd`](Self::reserve_ts_cmd) and retry.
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

    /// The `ReserveTs` to commit before [`hand_out`](Self::hand_out) can serve `count` timestamps.
    /// It reserves an extra [`RESERVE_WINDOW`] to save Raft round-trips.
    pub fn reserve_ts_cmd(&self, count: u64) -> PdCmd {
        let need = self.served + count.max(1);
        PdCmd::ReserveTs { upper: need.max(self.fsm.tso_upper()) + RESERVE_WINDOW }
    }

    /// The next timestamp this leader would hand out.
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
        // Moving the high-water back would let a leader reissue timestamps.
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
        // Without a durable log this replica would restart at zero and could reissue timestamps.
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

        // Reopened: entries below the compaction point are gone, so any state present before this
        // replica applies anything came from the snapshot.
        let storage = arcux_raft_wal::WalStorage::open(dir.path()).unwrap();
        let mut r = PdReplica::with_storage(1, vec![1], storage);
        let from_snapshot = r.fsm().tso_upper();
        assert!(from_snapshot > 0, "the snapshot alone seeded the watermark");
        assert_eq!(r.fsm().route(b"k").map(|p| p.node_id), Some(7), "and the placement view");

        // The tail above the snapshot replays once the node learns its commit index again.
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
        // An omitted table name resolves to it.
        assert_eq!(fsm.table_id(""), Some(DEFAULT_TABLE_ID));
        assert_eq!(fsm.catalog().len(), 1);
        // Not 0: a node reads 0 as "PD holds no catalog, nothing to adopt".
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
        // The regime is found from a key's prefix.
        assert_eq!(fsm.regime_for(&table_key(2, b"post7")), Regime::Ap);
        assert_eq!(fsm.regime_for(&table_key(1, b"o1")), Regime::Cp);
        // An undeclared id defaults to CP.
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
        // A restart replays the log. If a replay consumed an id, replicas would disagree about
        // every later table.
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

        // A follower that is ahead must keep its allocator: reissuing an id would give two tables
        // the same key range.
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

    /// Apply a node's heartbeat. `led` holds the regions it reports leading, each with its voters
    /// and the log index they are committed as of.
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

    /// Apply a heartbeat from `node` running on data directory `store`.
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
        // A later node must join the running group by membership change. Handing it the region as a
        // founding voter would allow split brain.
        let fsm = PdFsm::new();
        heartbeat(&fsm, 1, vec![]);
        heartbeat(&fsm, 2, vec![]);
        heartbeat(&fsm, 3, vec![]);
        let r = default_region(&fsm);
        assert_eq!(r.voters, vec![1], "members are fixed at founding");
        assert_eq!(r.desired, vec![1, 2, 3], "and grown toward the live nodes");
        // Node 3 is sent the region so it can join, though it is not a member.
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
        // Node 4 is not in the group it reports.
        heartbeat(&fsm, 4, vec![(id, vec![1, 2], 10)]);
        assert_eq!(default_region(&fsm).voters, vec![1, 2, 3]);

        // A later index alone is no news to the nodes.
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
        // Halfway through the swap, the lost one is still the one to go.
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 3, 4], 12)]);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 4]);
        heartbeat(&fsm, 1, vec![(id, vec![1, 2, 4], 13)]);
        assert_eq!(default_region(&fsm).voters, vec![1, 2, 4]);

        // Node 3 returns from a partition, still running its replica. It is told, and stays out.
        heartbeat(&fsm, 3, vec![(id, vec![], 0)]);
        assert_eq!(default_region(&fsm).desired, vec![1, 2, 4]);
        assert_eq!(fsm.assignment_for(3).len(), 1);
        // Restarted instead, it hosts nothing and is assigned nothing.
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
        // Nor is it handed out as a replacement.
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
        // Even if a conflicting heartbeat is applied, the binding never moves.
        heartbeat_from(&fsm, 2, "store-b");
        assert_eq!(fsm.store_conflict(2, "store-a"), None, "the first store still owns the id");
        // An older node sends no store id, so there is nothing to compare.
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

    /// Older snapshots have the region table where the tag now sits. A PD upgraded over an existing
    /// directory must still read them.
    #[test]
    fn a_snapshot_from_before_store_bindings_still_restores() {
        let a = PdFsm::new();
        heartbeat(&a, 1, vec![]);
        declare(&a, "orders", Regime::Cp);
        let mut old = a.snapshot();
        // Cut out the tagged section: the tag and a zero count.
        let at = old.windows(STORES_TAG.len()).position(|w| w == STORES_TAG).expect("tag present");
        old.drain(at..at + STORES_TAG.len() + 4);

        let b = PdFsm::new();
        assert!(b.restore(&old), "the older layout restores");
        assert_eq!(b.table_id("orders"), a.table_id("orders"), "and loses nothing it had");
        assert_eq!(b.store_conflict(1, "anything"), None, "no bindings, so no false conflicts");
    }

    /// Older entries in a durable PD log carry no store id.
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

    /// Which nodes are live decides who founds a region, so it must come from the log. Replicas that
    /// disagreed could tell two sets of nodes to found the same region.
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

    /// A second process under a node id already in use must not redirect the node's traffic to it.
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

//! Cluster membership and region placement: which data nodes are alive and which regions each owns.
//!
//! State is kept per node (`node_id -> {address, last_seen, health, regions}`). The routing view is
//! the union over live nodes.
//!
//! A data node is the authority on the regions it holds, so its report is taken as is.
//!
//! PD's leader times each node's silence with a [`SilenceWatch`], and records its verdict on every
//! replica with [`mark`](Membership::mark).

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::persist::{get_bytes, get_u32, get_u64, put_bytes};
use crate::region::TableId;
use crate::Region;

/// Wall-clock milliseconds since the Unix epoch, used to stamp heartbeats.
pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// How a range is served: `Cp` through a Raft group, `Ap` as a leaderless replica set.
///
/// The wire enum (`pd.Regime`) and the data node's `multiraft::Regime` convert at their boundaries,
/// which keeps this module free of proto types.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Regime {
    #[default]
    Cp,
    Ap,
}

/// One table in PD's catalog.
///
/// The id is the table's identity: it prefixes every key and fixes the table's range as
/// `[be32(id), be32(id + 1))`. The name is only a label PD resolves for clients.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub id: TableId,
    pub name: String,
    pub regime: Regime,
}

/// A region with its regime and the full replica set holding it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaSet {
    pub region: Region,
    pub regime: Regime,
    /// The region's actual Raft voters. Empty if the reporter did not say.
    pub voters: Vec<u64>,
    /// The voters PD wants: `voters`, with lost nodes replaced and live nodes added up to the
    /// replication target. Set only on PD's assignment; empty on a node's own report.
    pub desired: Vec<u64>,
    /// The Raft log index `voters` is committed as of; 0 if it is not known to be committed.
    pub voters_index: u64,
}

impl ReplicaSet {
    /// A region with no replica-set information, as an unreplicated node reports it.
    pub fn bare(region: Region) -> ReplicaSet {
        ReplicaSet {
            region,
            regime: Regime::Cp,
            voters: Vec::new(),
            desired: Vec::new(),
            voters_index: 0,
        }
    }
}

/// A region tagged with the node that owns it, as returned to a routing client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacedRegion {
    pub region: Region,
    pub node_id: u64,
    pub address: String,
    pub regime: Regime,
    /// The region's replica set; empty if the reporting node did not say.
    pub voters: Vec<u64>,
}

/// What PD believes about a node, from how long it has been silent. Any heartbeat makes it `Live`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Health {
    Live,
    /// Silent for a few seconds, perhaps restarting. It is not routed to and founds no region.
    Down,
    /// Silent so long that its replicas are rebuilt on other nodes.
    Lost,
}

/// One node's latest heartbeat: `(node id, last_seen, health)`.
pub type Heard = (u64, u64, Health);

/// Times each node's silence on PD's leader, by its own steady clock.
///
/// The wall-clock `last_seen` cannot be used: after PD itself was down, or its clock jumped, every
/// node would look long gone. A new leader therefore starts counting from zero.
#[derive(Default)]
pub struct SilenceWatch {
    /// Each node's `last_seen`, and when this leader first saw that value.
    heard: HashMap<u64, (u64, Instant)>,
}

impl SilenceWatch {
    /// The nodes to [`mark`](Membership::mark) as of `now`, with the health each one drops to.
    pub fn overdue(
        &mut self,
        nodes: &[Heard],
        now: Instant,
        down_after: Duration,
        lost_after: Duration,
    ) -> Vec<Heard> {
        let mut overdue = Vec::new();
        for &(id, last_seen, health) in nodes {
            let heard = self.heard.entry(id).or_insert((last_seen, now));
            if heard.0 != last_seen {
                *heard = (last_seen, now);
            }
            let silence = now.saturating_duration_since(heard.1);
            let verdict = if silence > lost_after {
                Health::Lost
            } else if silence > down_after {
                Health::Down
            } else {
                Health::Live
            };
            if verdict > health {
                overdue.push((id, last_seen, verdict));
            }
        }
        overdue
    }
}

struct NodeState {
    address: String,
    last_seen: u64,
    health: Health,
    regions: Vec<ReplicaSet>,
}

/// A decoded per-node view, ready to [`install`](Membership::install).
pub(crate) struct NodeView(BTreeMap<u64, NodeState>);

/// PD's registry of nodes and the regions placed on them.
pub struct Membership {
    nodes: Mutex<BTreeMap<u64, NodeState>>,
}

impl Membership {
    /// Serialize the per-node view into `out`, for PD's Raft snapshot.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        let nodes = self.nodes.lock().expect("membership poisoned");
        out.extend_from_slice(&(nodes.len() as u32).to_be_bytes());
        for (id, n) in nodes.iter() {
            out.extend_from_slice(&id.to_be_bytes());
            put_bytes(out, n.address.as_bytes());
            out.extend_from_slice(&n.last_seen.to_be_bytes());
            out.push(health_tag(n.health));
            out.extend_from_slice(&(n.regions.len() as u32).to_be_bytes());
            for rs in &n.regions {
                put_replica_set(out, rs);
            }
        }
    }

    /// Parse a per-node view written by [`encode_into`](Self::encode_into), without adopting it.
    /// Returns it with the number of bytes consumed. `None` on a malformed image.
    pub(crate) fn decode(bytes: &[u8]) -> Option<(NodeView, usize)> {
        let mut pos = 0usize;
        let mut nodes = BTreeMap::new();
        for _ in 0..get_u32(bytes, &mut pos)? {
            let id = get_u64(bytes, &mut pos)?;
            let address = String::from_utf8(get_bytes(bytes, &mut pos)?.to_vec()).ok()?;
            let last_seen = get_u64(bytes, &mut pos)?;
            let health = health_of(*bytes.get(pos)?)?;
            pos += 1;
            let mut regions = Vec::new();
            for _ in 0..get_u32(bytes, &mut pos)? {
                regions.push(get_replica_set(bytes, &mut pos)?);
            }
            nodes.insert(id, NodeState { address, last_seen, health, regions });
        }
        Some((NodeView(nodes), pos))
    }

    /// Replace the per-node view with a decoded one.
    pub(crate) fn install(&self, view: NodeView) {
        *self.nodes.lock().expect("membership poisoned") = view.0;
    }

    pub fn new() -> Membership {
        Membership { nodes: Mutex::new(BTreeMap::new()) }
    }

    /// Record a heartbeat from `node_id` at time `now` (ms). An empty report keeps the regions
    /// already on record: the node may have just restarted.
    pub fn heartbeat(&self, node_id: u64, address: String, reported: Vec<ReplicaSet>, now: u64) {
        let mut nodes = self.nodes.lock().expect("membership poisoned");
        let previous = nodes.remove(&node_id).map(|n| n.regions).unwrap_or_default();
        let regions = if reported.is_empty() { previous } else { reported };
        nodes.insert(node_id, NodeState { address, last_seen: now, health: Health::Live, regions });
    }

    /// Forget the regions of `node_id` that `keep` refuses.
    pub(crate) fn retain_regions(&self, node_id: u64, keep: impl Fn(&Region) -> bool) {
        let mut nodes = self.nodes.lock().expect("membership poisoned");
        if let Some(n) = nodes.get_mut(&node_id) {
            n.regions.retain(|rs| keep(&rs.region));
        }
    }

    /// Whether `node_id` last reported hosting region `region_id`.
    pub(crate) fn hosts(&self, node_id: u64, region_id: u64) -> bool {
        let nodes = self.nodes.lock().expect("membership poisoned");
        nodes.get(&node_id).is_some_and(|n| n.regions.iter().any(|rs| rs.region.id == region_id))
    }

    /// Every known node and its address, in node-id order. Sent with an assignment so a node can
    /// reach voters it was not told about at startup.
    pub fn node_addrs(&self) -> Vec<(u64, String)> {
        let nodes = self.nodes.lock().expect("membership poisoned");
        nodes.iter().map(|(id, n)| (*id, n.address.clone())).collect()
    }

    /// Every node's latest heartbeat, in id order.
    pub fn heard(&self) -> Vec<Heard> {
        let nodes = self.nodes.lock().expect("membership poisoned");
        nodes.iter().map(|(id, n)| (*id, n.last_seen, n.health)).collect()
    }

    /// The nodes in state `health`, in id order. Only `Live` ones may vote on a new region.
    pub fn nodes_in(&self, health: Health) -> Vec<u64> {
        let nodes = self.nodes.lock().expect("membership poisoned");
        nodes.iter().filter(|(_, n)| n.health == health).map(|(id, _)| *id).collect()
    }

    /// Lower a node's health, unless it has sent a heartbeat since `last_seen`. Returns whether
    /// anything changed.
    pub fn mark(&self, (node_id, last_seen, health): Heard) -> bool {
        let mut nodes = self.nodes.lock().expect("membership poisoned");
        match nodes.get_mut(&node_id) {
            Some(n) if n.last_seen == last_seen && health > n.health => {
                n.health = health;
                true
            }
            _ => false,
        }
    }

    /// The region covering `key` and the live node to send its requests to. That is the region's
    /// leader if known: only a leader reports voters.
    pub fn route(&self, key: &[u8]) -> Option<PlacedRegion> {
        let mut holders = self.list();
        holders.retain(|p| p.region.contains(key));
        let leader = holders.iter().position(|p| !p.voters.is_empty()).unwrap_or(0);
        (!holders.is_empty()).then(|| holders.swap_remove(leader))
    }

    /// Every region placed on a live node, sorted by start key.
    pub fn list(&self) -> Vec<PlacedRegion> {
        let nodes = self.nodes.lock().expect("membership poisoned");
        let mut out: Vec<PlacedRegion> = Vec::new();
        for (id, n) in nodes.iter().filter(|(_, n)| n.health == Health::Live) {
            out.extend(n.regions.iter().map(|rs| PlacedRegion {
                region: rs.region.clone(),
                node_id: *id,
                address: n.address.clone(),
                regime: rs.regime,
                voters: rs.voters.clone(),
            }));
        }
        out.sort_by(|a, b| a.region.start.cmp(&b.region.start));
        out
    }
}

impl Default for Membership {
    fn default() -> Self {
        Membership::new()
    }
}

/// Encoding tag for a regime. Explicit rather than `as u8`, so reordering the enum cannot change
/// the stored format.
pub(crate) fn regime_tag(regime: Regime) -> u8 {
    match regime {
        Regime::Cp => 0,
        Regime::Ap => 1,
    }
}

pub(crate) fn regime_of(tag: u8) -> Option<Regime> {
    match tag {
        0 => Some(Regime::Cp),
        1 => Some(Regime::Ap),
        _ => None,
    }
}

pub(crate) fn health_tag(health: Health) -> u8 {
    match health {
        Health::Live => 0,
        Health::Down => 1,
        Health::Lost => 2,
    }
}

pub(crate) fn health_of(tag: u8) -> Option<Health> {
    match tag {
        0 => Some(Health::Live),
        1 => Some(Health::Down),
        2 => Some(Health::Lost),
        _ => None,
    }
}

/// Encode a reported region: `region.rs`'s on-disk layout, then regime, voters and their index.
/// `desired` is left out, because PD computes it.
pub(crate) fn put_replica_set(out: &mut Vec<u8>, rs: &ReplicaSet) {
    out.extend_from_slice(&rs.region.id.to_be_bytes());
    out.extend_from_slice(&rs.region.epoch.to_be_bytes());
    put_bytes(out, &rs.region.start);
    put_bytes(out, &rs.region.end);
    out.push(regime_tag(rs.regime));
    put_ids(out, &rs.voters);
    out.extend_from_slice(&rs.voters_index.to_be_bytes());
}

pub(crate) fn get_replica_set(buf: &[u8], pos: &mut usize) -> Option<ReplicaSet> {
    let id = get_u64(buf, pos)?;
    let epoch = get_u64(buf, pos)?;
    let start = get_bytes(buf, pos)?.to_vec();
    let end = get_bytes(buf, pos)?.to_vec();
    let regime = regime_of(*buf.get(*pos)?)?;
    *pos += 1;
    let voters = get_ids(buf, pos)?;
    let voters_index = get_u64(buf, pos)?;
    let region = Region { id, start, end, epoch };
    Some(ReplicaSet { region, regime, voters, desired: Vec::new(), voters_index })
}

pub(crate) fn put_ids(out: &mut Vec<u8>, ids: &[u64]) {
    out.extend_from_slice(&(ids.len() as u32).to_be_bytes());
    ids.iter().for_each(|id| out.extend_from_slice(&id.to_be_bytes()));
}

pub(crate) fn get_ids(buf: &[u8], pos: &mut usize) -> Option<Vec<u64>> {
    (0..get_u32(buf, pos)?).map(|_| get_u64(buf, pos)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn region(id: u64, start: &[u8], end: &[u8], epoch: u64) -> Region {
        Region { id, start: start.to_vec(), end: end.to_vec(), epoch }
    }

    /// Heartbeat with bare regions (no voters).
    fn hb(m: &Membership, id: u64, addr: &str, regions: Vec<Region>, now: u64) {
        m.heartbeat(id, addr.into(), regions.into_iter().map(ReplicaSet::bare).collect(), now)
    }

    #[test]
    fn a_reported_region_keeps_its_regime_and_replica_set() {
        let m = Membership::new();
        let rs = ReplicaSet {
            region: region(1, b"", b"", 1),
            regime: Regime::Ap,
            voters: vec![1, 2, 3],
            desired: Vec::new(),
            voters_index: 0,
        };
        m.heartbeat(1, "http://a".into(), vec![rs], 100);

        let placed = m.route(b"k").unwrap();
        assert_eq!(placed.regime, Regime::Ap);
        assert_eq!(placed.voters, vec![1, 2, 3]);
    }

    #[test]
    fn pd_hands_out_every_node_address() {
        let m = Membership::new();
        hb(&m, 2, "http://b", vec![], 100);
        hb(&m, 1, "http://a", vec![], 100);
        assert_eq!(
            m.node_addrs(),
            vec![(1, "http://a".to_string()), (2, "http://b".to_string())],
            "node-id order, so every replica computes the same assignment"
        );
    }

    #[test]
    fn only_live_nodes_are_voters() {
        let m = Membership::new();
        hb(&m, 1, "http://a", vec![], 1_000);
        hb(&m, 2, "http://b", vec![], 100);
        assert_eq!(m.nodes_in(Health::Live), vec![1, 2]);

        // Node 2 stops heartbeating, so it must not be given new regions to vote on.
        assert!(m.mark((2, 100, Health::Down)));
        assert_eq!(m.nodes_in(Health::Live), vec![1]);
    }

    #[test]
    fn encode_decode_round_trips_every_node_field() {
        let a = Membership::new();
        // Node 1 carries a regime and a replica set, which PD's log compaction must not lose.
        a.heartbeat(
            1,
            "http://n1".into(),
            vec![ReplicaSet {
                region: region(1, b"", b"m", 2),
                regime: Regime::Ap,
                voters: vec![1, 2, 3],
                desired: Vec::new(),
                voters_index: 7,
            }],
            8_900,
        );
        hb(&a, 2, "http://n2", vec![region(2, b"m", b"", 2)], 1_000);
        hb(&a, 3, "http://n3", vec![], 1_000);
        assert!(a.mark((2, 1_000, Health::Down)) && a.mark((3, 1_000, Health::Lost)));

        let mut bytes = Vec::new();
        a.encode_into(&mut bytes);
        let b = Membership::new();
        let (view, read) = Membership::decode(&bytes).expect("decodes");
        assert_eq!(read, bytes.len());
        b.install(view);

        assert_eq!(b.list().len(), a.list().len());
        let placed = b.route(b"a").expect("address and regions survive");
        assert_eq!(placed.node_id, 1);
        assert_eq!(placed.regime, Regime::Ap, "the regime survives");
        assert_eq!(placed.voters, vec![1, 2, 3], "the replica set survives");
        let health: Vec<Health> = b.heard().into_iter().map(|(_, _, h)| h).collect();
        assert_eq!(health, [Health::Live, Health::Down, Health::Lost]);
    }

    #[test]
    fn a_key_routes_to_its_regions_leader() {
        let m = Membership::new();
        for node in 1..=3u64 {
            let voters = if node == 2 { vec![1, 2, 3] } else { vec![] };
            let rs = ReplicaSet { voters, ..ReplicaSet::bare(region(1, b"", b"", 1)) };
            m.heartbeat(node, format!("http://{node}"), vec![rs], 100);
        }
        assert_eq!(m.route(b"k").unwrap().node_id, 2, "the others would only redirect");
        (1..=3).for_each(|node| assert!(m.mark((node, 100, Health::Down))));
        assert!(m.route(b"k").is_none());
    }

    #[test]
    fn second_node_does_not_clobber_the_first() {
        let m = Membership::new();
        hb(&m, 1, "http://a", vec![region(1, b"", b"m", 2)], 100);
        hb(&m, 2, "http://b", vec![region(2, b"m", b"", 2)], 100);

        assert_eq!(m.route(b"a").unwrap().node_id, 1);
        assert_eq!(m.route(b"z").unwrap().node_id, 2);
        assert_eq!(m.list().len(), 2);
    }

    #[test]
    fn a_silent_node_is_down_then_lost_until_it_heartbeats() {
        let m = Membership::new();
        let mut watch = SilenceWatch::default();
        let start = Instant::now();
        let mut look = |after: u64| {
            let (down, lost) = (Duration::from_secs(6), Duration::from_secs(300));
            let overdue = watch.overdue(&m.heard(), start + Duration::from_secs(after), down, lost);
            overdue.into_iter().filter(|o| m.mark(*o)).map(|(_, _, health)| health).collect::<Vec<_>>()
        };
        // The stamp is hours old, as after a PD outage. Only silence this leader saw counts.
        hb(&m, 1, "http://a", vec![region(1, b"", b"", 1)], 1);
        assert!(look(0).is_empty());
        assert!(look(6).is_empty());
        assert_eq!(look(7), [Health::Down]);
        assert!(m.route(b"x").is_none());
        assert!(look(299).is_empty());
        assert_eq!(look(301), [Health::Lost]);

        hb(&m, 1, "http://a", vec![region(1, b"", b"", 1)], 2);
        assert!(m.route(b"x").is_some());
        assert!(look(302).is_empty(), "the count starts over");
        assert_eq!(look(309), [Health::Down]);
    }

    /// A heartbeat can commit between the leader's verdict and its entry in the log.
    #[test]
    fn a_node_heard_from_since_the_verdict_is_not_marked() {
        let m = Membership::new();
        hb(&m, 1, "http://a", vec![], 1);
        hb(&m, 1, "http://a", vec![], 2);
        assert!(!m.mark((1, 1, Health::Lost)));
        assert_eq!(m.nodes_in(Health::Live), vec![1]);
    }

    #[test]
    fn a_restarted_node_keeps_its_regions_until_it_reports() {
        let m = Membership::new();
        hb(&m, 1, "http://a", vec![region(1, b"", b"", 1)], 100);
        hb(&m, 1, "http://a", vec![], 200);
        assert_eq!(m.route(b"z").unwrap().region.id, 1);
    }
}

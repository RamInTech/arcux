//! The registry of region Raft groups on one node.
//!
//! All groups share one `RaftService`, and each RPC's `group_id` selects the group. They also share
//! one engine, which is safe because regions own disjoint key ranges.
//! [`crate::AppState::open_multiraft`] builds the groups.

use std::collections::HashMap;
use std::sync::RwLock;

use crate::raft_group::RaftGroup;

/// How a region is served. `Cp` is Percolator + Raft + TSO: Snapshot Isolation, needs a majority.
/// `Ap` is leaderless with HLC and Last-Writer-Wins: always available, eventually consistent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Regime {
    Cp,
    Ap,
}

impl From<arcux_pd::Regime> for Regime {
    fn from(regime: arcux_pd::Regime) -> Regime {
        match regime {
            arcux_pd::Regime::Cp => Regime::Cp,
            arcux_pd::Regime::Ap => Regime::Ap,
        }
    }
}

/// A region this node hosts: its range, regime and replica set.
pub struct RegionPlacement {
    pub region_id: u64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub epoch: u64,
    pub regime: Regime,
    /// All replica node ids, including this node. Empty for a blank replica that will be added
    /// later.
    pub voters: Vec<u64>,
    /// The other replicas' serving addresses, excluding this node.
    pub peers: HashMap<u64, String>,
}

/// The node's region groups, keyed by region id (the wire `group_id`). Groups can be added at
/// runtime.
pub struct MultiRaft {
    groups: RwLock<HashMap<u64, RaftGroup>>,
}

impl MultiRaft {
    pub fn new(groups: HashMap<u64, RaftGroup>) -> MultiRaft {
        MultiRaft { groups: RwLock::new(groups) }
    }

    pub fn all(&self) -> Vec<RaftGroup> {
        self.groups.read().unwrap().values().cloned().collect()
    }

    /// The group for `region_id`, if this node hosts it.
    pub fn group(&self, region_id: u64) -> Option<RaftGroup> {
        self.groups.read().unwrap().get(&region_id).cloned()
    }

    /// Add a group at runtime. If the region is already hosted, keeps and returns the existing
    /// group.
    pub fn insert(&self, region_id: u64, group: RaftGroup) -> RaftGroup {
        self.groups.write().unwrap().entry(region_id).or_insert(group).clone()
    }

    /// Forget a group. The caller stops it.
    pub fn remove(&self, region_id: u64) -> Option<RaftGroup> {
        self.groups.write().unwrap().remove(&region_id)
    }

    /// Stop every group. Called when the node stops.
    pub fn shutdown(&self) {
        for g in self.groups.read().unwrap().values() {
            g.shutdown();
        }
    }
}

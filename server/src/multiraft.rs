//! The region Raft groups on one node, selected by each RPC's `group_id`. They share one engine,
//! which is safe because regions own disjoint key ranges.

use std::collections::HashMap;
use std::sync::RwLock;

use crate::raft_group::RaftGroup;

/// `Cp` is Percolator + Raft: Snapshot Isolation, needs a majority. `Ap` is leaderless and
/// last-writer-wins: always available, eventually consistent.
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

pub struct RegionPlacement {
    pub region_id: u64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub epoch: u64,
    pub regime: Regime,
    /// Includes this node. Empty for a blank replica that will be added later.
    pub voters: Vec<u64>,
    /// Excludes this node.
    pub peers: HashMap<u64, String>,
}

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

    pub fn group(&self, region_id: u64) -> Option<RaftGroup> {
        self.groups.read().unwrap().get(&region_id).cloned()
    }

    /// If the region is already hosted, keeps and returns the existing group.
    pub fn insert(&self, region_id: u64, group: RaftGroup) -> RaftGroup {
        self.groups.write().unwrap().entry(region_id).or_insert(group).clone()
    }

    /// The caller stops it.
    pub fn remove(&self, region_id: u64) -> Option<RaftGroup> {
        self.groups.write().unwrap().remove(&region_id)
    }

    pub fn shutdown(&self) {
        for g in self.groups.read().unwrap().values() {
            g.shutdown();
        }
    }
}

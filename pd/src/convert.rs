//! Conversions between the in-memory region types and their `pd` wire form, kept here so the core
//! modules stay free of proto types.
//!
//! `Region.node_id` and `address` stay unset; PD takes them from the heartbeat that carries them.

use arcux_rpc::pd;

use crate::cluster::Table;
use crate::{Regime, Region, ReplicaSet};

/// Replica set to wire region. Ownership stays unset.
pub fn replica_set_to_proto(rs: &ReplicaSet) -> pd::Region {
    pd::Region {
        id: rs.region.id,
        start_key: rs.region.start.clone(),
        end_key: rs.region.end.clone(),
        epoch: rs.region.epoch,
        node_id: 0,
        address: String::new(),
        regime: regime_to_proto(rs.regime) as i32,
        voters: rs.voters.clone(),
        desired: rs.desired.clone(),
        voters_index: rs.voters_index,
    }
}

/// Wire region to replica set. A peer that omits the regime and voters decodes to `Cp` with no
/// voters, the same as an unreplicated node.
pub fn replica_set_from_proto(r: &pd::Region) -> ReplicaSet {
    ReplicaSet {
        region: from_proto(r),
        regime: regime_from_proto(r.regime),
        voters: r.voters.clone(),
        desired: r.desired.clone(),
        voters_index: r.voters_index,
    }
}

pub fn regime_to_proto(regime: Regime) -> pd::Regime {
    match regime {
        Regime::Cp => pd::Regime::Cp,
        Regime::Ap => pd::Regime::Ap,
    }
}

/// Wire regime to in-memory. An unknown value decodes to `Cp`, so a range's guarantee is never
/// silently weakened.
pub fn regime_from_proto(regime: i32) -> Regime {
    match pd::Regime::try_from(regime) {
        Ok(pd::Regime::Ap) => Regime::Ap,
        _ => Regime::Cp,
    }
}

pub fn table_to_proto(t: &Table) -> pd::TableDecl {
    pd::TableDecl { name: t.name.clone(), regime: regime_to_proto(t.regime) as i32, id: t.id }
}

pub fn node_addr_to_proto(node_id: u64, address: &str) -> pd::NodeAddr {
    pd::NodeAddr { node_id, address: address.to_string() }
}

/// Wire region to in-memory region, dropping ownership.
pub fn from_proto(r: &pd::Region) -> Region {
    Region { id: r.id, start: r.start_key.clone(), end: r.end_key.clone(), epoch: r.epoch }
}

/// Build a `ListTables` reply. `conflicts` is always empty, because
/// only PD declares tables and so nodes cannot disagree about one.
pub fn list_tables_response(tables: Vec<Table>) -> pd::ListTablesResponse {
    pd::ListTablesResponse {
        tables: tables.iter().map(table_to_proto).collect(),
        conflicts: Vec::new(),
    }
}

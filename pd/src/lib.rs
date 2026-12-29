//! The Placement Driver (PD): the cluster's coordination authority.
//!
//! PD hands out the timestamps that order transactions, owns the table catalog and region
//! placement, and routes keys to nodes. Data nodes and KV clients both call it over the
//! `pd.PdService` gRPC contract.
//!
//! [`replicated`] keeps PD's state in a state machine ([`PdFsm`]) driven by [`arcux_raft`], so losing
//! a leader loses no placement and reissues no timestamp. [`raft_group`] and [`raft_server`] run it
//! over gRPC. A single PD is a group of one.

pub mod cluster;
pub mod convert;
pub mod format;
mod persist;
pub mod raft_group;
pub mod raft_server;
pub mod raft_wire;
pub mod region;
pub mod replicated;

pub use cluster::{Health, Membership, PlacedRegion, Regime, ReplicaSet};
pub use raft_group::{PdGroup, PdGroupOptions};
pub use region::{
    region_id, strip_table_prefix, table_id_of, table_key, table_prefix, table_range, Region, RegionRegistry,
    TableId, DEFAULT_TABLE_ID, DEFAULT_TABLE_NAME,
};
pub use replicated::{PdCmd, PdFsm, PdReplica, Ready};

/// Bind a server's listening socket, with a readable error when the port is already taken. `what`
/// names the program in that error.
pub async fn bind(addr: std::net::SocketAddr, what: &str) -> std::io::Result<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(addr).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::AddrInUse {
            std::io::Error::new(
                e.kind(),
                format!("{addr} is already in use — is another {what} running there?"),
            )
        } else {
            e
        }
    })
}

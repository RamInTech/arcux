//! The Placement Driver (PD): hands out timestamps, owns the table catalog and region placement,
//! and routes keys to nodes. Its state is replicated with Raft; a single PD is a group of one.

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

/// Bind a socket, with a readable error when the port is already taken.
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

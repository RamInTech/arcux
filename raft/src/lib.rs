//! A Raft consensus core, following Figure 2 of the Raft paper (Ongaro & Ousterhout).
//!
//! It covers leader election, log replication, the commit rules, snapshots and membership changes.
//! It has no transport, clock or threads, so tests can drive a whole cluster deterministically (see
//! `tests/cluster.rs`).
//!
//! The core reaches the outside world only through:
//! - [`Storage`]: durable term, vote and log. [`MemStorage`] is here; the durable `WalStorage` is
//!   in the `arcux-raft-wal` crate.
//! - [`Message`] and [`Entry`]: the transport converts these to and from `raft.proto`.
//!
//! # Driving a node
//! ```
//! use arcux_raft::{Config, MemStorage, RaftNode};
//! let mut n = RaftNode::new(Config::new(1, vec![1]), MemStorage::new());
//! while !n.is_leader() {
//!     n.tick(); // a single-node group elects itself
//! }
//! let idx = n.propose(b"hello".to_vec()).unwrap();
//! assert_eq!(idx, 1);
//! assert_eq!(n.take_committed().len(), 1);
//! ```
//!
//! # Snapshots and membership
//! A node snapshots its committed state and discards the log below it. A replica that needs
//! discarded entries gets the [`Snapshot`] instead. Members change one at a time through
//! [`RaftNode::propose_conf_change`], and the log and snapshot both record the resulting
//! membership.

pub mod message;
pub mod node;
pub mod storage;

pub use message::{ConfChange, Entry, EntryType, HardState, Message, MessageBody};
pub use node::{Config, ProposeError, RaftNode, Role};
pub use storage::{MemStorage, Snapshot, Storage};

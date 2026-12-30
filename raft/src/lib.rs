//! A Raft consensus core, following Figure 2 of the Raft paper.
//!
//! It has no transport, clock or threads, so tests can drive a whole cluster deterministically. It
//! reaches the outside world only through [`Storage`] and [`Message`].
//!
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

pub mod message;
pub mod node;
pub mod storage;

pub use message::{ConfChange, Entry, EntryType, HardState, Message, MessageBody};
pub use node::{Config, ProposeError, RaftNode, Role};
pub use storage::{MemStorage, Snapshot, Storage};

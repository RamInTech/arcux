//! Engine error type.

use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),

    /// On-disk data failed an integrity check. A torn WAL tail is not corruption. Also used for a
    /// failed group fsync and a stopped committer.
    #[error("corruption: {0}")]
    Corruption(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Percolator prewrite conflict: the key is locked, or it has a commit newer than `start_ts`.
    #[error("transaction conflict: {0}")]
    Conflict(String),

    /// The lock's transaction is still pending. Back off and retry.
    #[error("key is locked (txn still in flight): {0}")]
    KeyIsLocked(String),
}

impl Error {
    pub fn corruption(msg: impl Into<String>) -> Error {
        Error::Corruption(msg.into())
    }
    pub fn invalid(msg: impl Into<String>) -> Error {
        Error::InvalidArgument(msg.into())
    }
    pub fn conflict(msg: impl Into<String>) -> Error {
        Error::Conflict(msg.into())
    }
}

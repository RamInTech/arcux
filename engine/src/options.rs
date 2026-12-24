//! Engine configuration.

use std::path::PathBuf;

/// How a group commit is pushed to stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncMode {
    /// `File::sync_all` after each group commit. Survives `kill -9` and power loss. On macOS, std
    /// already implements this with `F_FULLFSYNC`.
    Fsync,
    /// Explicit `fcntl(F_FULLFSYNC)` on macOS, to flush the drive cache. `sync_all` elsewhere.
    FullFsync,
    /// No fsync, for tests and benchmarks. Survives `kill -9` through the OS page cache, but not
    /// power loss or an OS crash.
    None,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub data_dir: PathBuf,
    /// Freeze the active memtable once its estimated size in bytes reaches this.
    pub memtable_size_threshold: usize,
    pub fsync_mode: FsyncMode,
}

impl Options {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Options {
            data_dir: data_dir.into(),
            memtable_size_threshold: 4 * 1024 * 1024,
            fsync_mode: FsyncMode::Fsync,
        }
    }

    /// Override the freeze threshold. A small value forces many flushes in tests.
    pub fn with_memtable_threshold(mut self, bytes: usize) -> Self {
        self.memtable_size_threshold = bytes;
        self
    }

    pub fn with_fsync_mode(mut self, mode: FsyncMode) -> Self {
        self.fsync_mode = mode;
        self
    }
}

use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncMode {
    /// Survives `kill -9` and power loss.
    Fsync,
    /// Explicit `F_FULLFSYNC` on macOS; `sync_all` elsewhere.
    FullFsync,
    /// Survives `kill -9` but not power loss. For tests and benchmarks.
    None,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub data_dir: PathBuf,
    pub memtable_size_threshold: usize,
    pub fsync_mode: FsyncMode,
    /// Merge SSTables in the background. Off only for tests and benchmarks that need many files.
    pub compaction: bool,
}

impl Options {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Options {
            data_dir: data_dir.into(),
            memtable_size_threshold: 4 * 1024 * 1024,
            fsync_mode: FsyncMode::Fsync,
            compaction: true,
        }
    }

    pub fn with_memtable_threshold(mut self, bytes: usize) -> Self {
        self.memtable_size_threshold = bytes;
        self
    }

    pub fn with_fsync_mode(mut self, mode: FsyncMode) -> Self {
        self.fsync_mode = mode;
        self
    }

    pub fn with_compaction(mut self, on: bool) -> Self {
        self.compaction = on;
        self
    }
}

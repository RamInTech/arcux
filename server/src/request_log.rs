//! Optional logging of every read and write to stderr.

use std::sync::atomic::{AtomicBool, Ordering};

use arcux_engine::keys::decode_data_key;
use arcux_engine::{Cf, WriteBatch};

use crate::catalog;

static LOG_REQUESTS: AtomicBool = AtomicBool::new(false);

/// Log every read and write to stderr from now on. Off by default: the log is written inline, so
/// one slow write to it stalls every request on the node.
pub fn log_requests() {
    LOG_REQUESTS.store(true, Ordering::Relaxed);
}

pub(crate) fn logs_requests() -> bool {
    LOG_REQUESTS.load(Ordering::Relaxed)
}

/// Log one KV operation to stderr. CP writes are logged on every replica as they apply, AP writes
/// on the receiving node and each peer, and reads only where they are served.
///
/// `key` is a stored key, shown as `table/key`, or `#id/key` if the table is unknown.
pub(crate) fn log_kv(tables: &catalog::Tables, region: u64, node: u64, what: &str, key: &[u8], ts: u64) {
    if !logs_requests() {
        return;
    }
    eprintln!("[kv region {region}] node {node}: {what} {} @ {ts}", tables.render_key(key));
}

pub(crate) fn log_committed_write(tables: &catalog::Tables, region: u64, node: u64, batch: &WriteBatch) {
    if !logs_requests() {
        return;
    }
    for op in &batch.ops {
        if op.cf() == Cf::Write {
            if let Some((user_key, commit_ts)) = decode_data_key(op.key()) {
                log_kv(tables, region, node, "committed (raft)", &user_key, commit_ts);
            }
        }
    }
}

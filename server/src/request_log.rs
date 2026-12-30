//! Optional logging of every read and write to stderr.

use std::sync::atomic::{AtomicBool, Ordering};

use arcux_engine::keys::decode_data_key;
use arcux_engine::{Cf, WriteBatch};

use crate::catalog;

static LOG_REQUESTS: AtomicBool = AtomicBool::new(false);

/// Off by default: the log is written inline, so one slow write to it stalls every request.
pub fn log_requests() {
    LOG_REQUESTS.store(true, Ordering::Relaxed);
}

pub(crate) fn logs_requests() -> bool {
    LOG_REQUESTS.load(Ordering::Relaxed)
}

/// `key` is a stored key, shown as `table/key`.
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

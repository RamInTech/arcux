//! Where a node gets its CP timestamps.

use std::sync::Arc;

use arcux_rpc::pd;
use tonic::Status;

use crate::hlc::Hlc;
use crate::pd_link;

/// `now` may block, so call it only on a blocking thread. It fails when PD is unreachable, because
/// a timestamp from anywhere else could repeat one PD already issued.
pub trait TimestampSource: Send + Sync {
    fn now(&self) -> Result<u64, TsoUnavailable>;
}

#[derive(Debug)]
pub struct TsoUnavailable(pub String);

impl std::fmt::Display for TsoUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "timestamp oracle unavailable — CP transactions need PD ({})", self.0)
    }
}

impl std::error::Error for TsoUnavailable {}

impl From<TsoUnavailable> for Status {
    fn from(e: TsoUnavailable) -> Status {
        Status::unavailable(e.to_string())
    }
}

/// For a node with no PD. Same timestamp layout as PD's.
pub struct LocalClock(Hlc);

impl LocalClock {
    pub fn new() -> LocalClock {
        LocalClock(Hlc::new(0))
    }
}

impl Default for LocalClock {
    fn default() -> Self {
        LocalClock::new()
    }
}

impl TimestampSource for LocalClock {
    fn now(&self) -> Result<u64, TsoUnavailable> {
        Ok(self.0.now())
    }
}

/// PD's oracle. Calls waiting at the same moment share one request.
///
/// Never cache timestamps: once another node takes a newer one, a write using a cached one would
/// land beneath committed versions, and a read would miss them.
pub(crate) struct PdClock {
    pd: Arc<pd_link::PdLink>,
    handle: tokio::runtime::Handle,
    queue: Arc<std::sync::Mutex<TsQueue>>,
}

#[derive(Default)]
struct TsQueue {
    waiting: Vec<std::sync::mpsc::Sender<Result<u64, TsoUnavailable>>>,
    /// Whether a task is already draining `waiting`.
    draining: bool,
}

impl PdClock {
    pub(crate) fn new(pd: Arc<pd_link::PdLink>) -> PdClock {
        PdClock { pd, handle: tokio::runtime::Handle::current(), queue: Arc::default() }
    }

    /// A call that arrives while a request is out waits for the next one, because PD may already
    /// have issued this one's.
    async fn drain(pd: Arc<pd_link::PdLink>, queue: Arc<std::sync::Mutex<TsQueue>>) {
        loop {
            let batch = {
                let mut q = queue.lock().expect("ts queue poisoned");
                if q.waiting.is_empty() {
                    q.draining = false;
                    return;
                }
                std::mem::take(&mut q.waiting)
            };
            let count = batch.len() as u32;
            let first = pd
                .call(|mut c| async move { c.get_timestamp(pd::GetTimestampRequest { count }).await })
                .await
                .map(|resp| resp.timestamp)
                .map_err(|s| s.message().to_string());
            for (i, caller) in batch.into_iter().enumerate() {
                let _ = caller.send(first.clone().map(|ts| ts + i as u64).map_err(TsoUnavailable));
            }
        }
    }
}

impl TimestampSource for PdClock {
    fn now(&self) -> Result<u64, TsoUnavailable> {
        let (tx, rx) = std::sync::mpsc::channel();
        let start_draining = {
            let mut q = self.queue.lock().expect("ts queue poisoned");
            q.waiting.push(tx);
            !std::mem::replace(&mut q.draining, true)
        };
        if start_draining {
            self.handle.spawn(PdClock::drain(self.pd.clone(), self.queue.clone()));
        }
        rx.recv().unwrap_or_else(|_| Err(TsoUnavailable("the node is shutting down".into())))
    }
}

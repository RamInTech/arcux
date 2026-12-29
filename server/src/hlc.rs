//! A per-node hybrid logical clock (HLC): the timestamp source for AP writes.
//!
//! AP writes have no leader and no central clock, so each node stamps its own. A stamp is a `u64`
//! with physical milliseconds in the high bits and a logical counter in the low [`LOGICAL_BITS`],
//! the same layout as the TSO. The lowest [`NODE_BITS`] of the counter hold the node id, so two
//! nodes never issue the same stamp. Replicas could not agree on the winner of two equal stamps.
//!
//! [`observe`](Hlc::observe) moves the clock past every stamp received from a peer, so a node never
//! stamps a later write below one it has already seen. Last-Writer-Wins relies on this.

use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// Width of the logical (low) part, matching the TSO.
pub const LOGICAL_BITS: u32 = 18;

/// Node ids are told apart modulo 256. That leaves 1024 stamps per millisecond; a node that needs
/// more runs slightly ahead of its wall clock.
const NODE_BITS: u32 = 8;

/// Split a hybrid timestamp into `(physical_ms, logical)`.
#[inline]
pub fn split(ts: u64) -> (u64, u64) {
    (ts >> LOGICAL_BITS, ts & ((1 << LOGICAL_BITS) - 1))
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct Hlc {
    /// The last timestamp issued or observed.
    last: Mutex<u64>,
    node: u64,
}

impl Hlc {
    pub fn new(node_id: u64) -> Hlc {
        Hlc { last: Mutex::new(0), node: node_id % (1 << NODE_BITS) }
    }

    /// Issue the next timestamp: greater than every earlier `now` or `observe`, and never behind
    /// the wall clock.
    pub fn now(&self) -> u64 {
        let mut last = self.last.lock().expect("hlc poisoned");
        let physical_floor = now_ms() << (LOGICAL_BITS - NODE_BITS);
        let tick = ((*last >> NODE_BITS) + 1).max(physical_floor);
        *last = tick << NODE_BITS | self.node;
        *last
    }

    /// Move the clock up to a timestamp seen on an incoming write, so the next `now` exceeds it.
    pub fn observe(&self, remote: u64) {
        let mut last = self.last.lock().expect("hlc poisoned");
        *last = (*last).max(remote);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_is_strictly_monotonic() {
        let hlc = Hlc::new(1);
        let mut prev = 0;
        for _ in 0..1000 {
            let t = hlc.now();
            assert!(t > prev, "HLC must strictly increase: {t} <= {prev}");
            prev = t;
        }
    }

    #[test]
    fn two_nodes_never_issue_the_same_stamp() {
        let (a, b) = (Hlc::new(1), Hlc::new(2));
        let from_a: std::collections::HashSet<u64> = (0..5000).map(|_| a.now()).collect();
        assert!((0..5000).all(|_| !from_a.contains(&b.now())));
    }

    #[test]
    fn observe_pulls_the_clock_forward() {
        let hlc = Hlc::new(1);
        let a = hlc.now();
        // A node whose wall clock is ahead.
        let remote = a + 1_000_000;
        hlc.observe(remote);
        assert!(hlc.now() > remote, "now() must exceed an observed remote timestamp");
    }

    #[test]
    fn physical_component_tracks_wall_clock() {
        let hlc = Hlc::new(1);
        let (phys, _) = split(hlc.now());
        // Epoch milliseconds, so well past 2020.
        assert!(phys > 1_600_000_000_000, "physical component should be epoch-ms");
    }
}

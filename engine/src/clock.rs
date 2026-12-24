//! An in-process timestamp source, for an engine used without the Placement Driver.
//!
//! Each [`Tso::now`] is strictly larger than the last, so a `commit_ts` taken after its `start_ts`
//! is always greater. Percolator's snapshot isolation depends on this.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug)]
pub struct Tso {
    next: AtomicU64,
}

impl Tso {
    /// Starts at 1; 0 is reserved as "before everything".
    pub fn new() -> Tso {
        Tso { next: AtomicU64::new(1) }
    }

    pub fn now(&self) -> u64 {
        self.next.fetch_add(1, Ordering::SeqCst)
    }
}

impl Default for Tso {
    fn default() -> Self {
        Tso::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strictly_monotonic() {
        let tso = Tso::new();
        let a = tso.now();
        let b = tso.now();
        let c = tso.now();
        assert!(a < b && b < c);
    }
}

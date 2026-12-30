//! A local timestamp source: each [`Tso::now`] is larger than the last.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug)]
pub struct Tso {
    next: AtomicU64,
}

impl Tso {
    /// 0 is reserved as "before everything".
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

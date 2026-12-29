//! Regions, the unit of range-sharding, and the registry that owns them. Also the table-id key
//! encoding that defines region boundaries.
//!
//! A region owns a half-open key range `[start, end)` and has a stable `id` and an `epoch`. The
//! epoch grows whenever the range changes, which makes stale routing detectable: a client stamps
//! its cached `(id, epoch)` on each request, and the holder rejects an old epoch with
//! `RegionStale` so the client re-routes.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use arcux_engine::fsutil::{atomic_write, read_optional};

use crate::persist::{get_bytes, get_u32, get_u64, put_bytes};

const REGIONS_FILE: &str = "regions";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Region {
    pub id: u64,
    /// Inclusive lower bound. Empty means the start of the keyspace.
    pub start: Vec<u8>,
    /// Exclusive upper bound. Empty means the end of the keyspace.
    pub end: Vec<u8>,
    /// Bumped on every range change.
    pub epoch: u64,
}

impl Region {
    pub fn contains(&self, key: &[u8]) -> bool {
        // An empty `start` needs no special case: every key is `>=` the empty slice.
        key >= self.start.as_slice() && (self.end.is_empty() || key < self.end.as_slice())
    }
}

struct State {
    /// Sorted by `start`, contiguous and non-overlapping.
    regions: Vec<Region>,
    next_id: u64,
}

/// A set of regions that can be split: a data node's persistent table, or PD's in-memory one.
pub struct RegionRegistry {
    state: Mutex<State>,
    /// Where the table is persisted. `None` means in-memory only.
    path: Option<PathBuf>,
}

impl RegionRegistry {
    /// An in-memory registry with one region covering the whole keyspace.
    pub fn in_memory() -> RegionRegistry {
        RegionRegistry {
            state: Mutex::new(State { regions: vec![whole_keyspace(1)], next_id: 2 }),
            path: None,
        }
    }

    /// An in-memory registry with no regions.
    pub fn empty() -> RegionRegistry {
        RegionRegistry { state: Mutex::new(State { regions: Vec::new(), next_id: 1 }), path: None }
    }

    /// Open a persistent registry under `dir`. On first start it holds one whole-keyspace region.
    pub fn open(dir: impl AsRef<Path>) -> std::io::Result<RegionRegistry> {
        Self::open_inner(dir, true, 2)
    }

    /// Like [`open`](Self::open), but a fresh node starts with no regions. Used with a PD, which
    /// assigns the regions a node [`adopt`](Self::adopt)s, so no two nodes each claim the whole
    /// keyspace.
    ///
    /// `node_id` namespaces the ids minted by [`split`](Self::split) (see [`region_id`]).
    pub fn open_empty(dir: impl AsRef<Path>, node_id: u64) -> std::io::Result<RegionRegistry> {
        Self::open_inner(dir, false, region_id(node_id, 1))
    }

    fn open_inner(
        dir: impl AsRef<Path>,
        bootstrap: bool,
        empty_next_id: u64,
    ) -> std::io::Result<RegionRegistry> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let path = dir.join(REGIONS_FILE);
        let state = match read_optional(&path)? {
            Some(bytes) => decode_state(&bytes)
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "region table corrupt"))?,
            None if bootstrap => State { regions: vec![whole_keyspace(1)], next_id: 2 },
            None => State { regions: Vec::new(), next_id: empty_next_id },
        };
        let reg = RegionRegistry { state: Mutex::new(state), path: Some(path) };
        reg.persist()?; // materialize the table on first start
        Ok(reg)
    }

    pub fn route(&self, key: &[u8]) -> Option<Region> {
        let g = self.state.lock().expect("registry poisoned");
        g.regions.iter().find(|r| r.contains(key)).cloned()
    }

    pub fn by_id(&self, id: u64) -> Option<Region> {
        let g = self.state.lock().expect("registry poisoned");
        g.regions.iter().find(|r| r.id == id).cloned()
    }

    pub fn list(&self) -> Vec<Region> {
        self.state.lock().expect("registry poisoned").regions.clone()
    }

    /// Split the region containing `split_key` at that key and return `(left, right)`. The left
    /// half keeps the id, the right half gets a fresh one, and both get a new epoch. Errors if
    /// `split_key` is not strictly inside a region.
    pub fn split(&self, split_key: &[u8]) -> std::io::Result<(Region, Region)> {
        let result = {
            let mut g = self.state.lock().expect("registry poisoned");
            let Some(idx) = g.regions.iter().position(|r| r.contains(split_key)) else {
                return Err(invalid("split_key is outside every region"));
            };
            let target = g.regions[idx].clone();
            if split_key <= target.start.as_slice() {
                return Err(invalid("split_key must be strictly greater than the region start"));
            }
            let new_epoch = target.epoch + 1;
            let right_id = g.next_id;
            g.next_id += 1;

            let left = Region {
                id: target.id,
                start: target.start.clone(),
                end: split_key.to_vec(),
                epoch: new_epoch,
            };
            let right = Region {
                id: right_id,
                start: split_key.to_vec(),
                end: target.end.clone(),
                epoch: new_epoch,
            };
            g.regions[idx] = left.clone();
            g.regions.insert(idx + 1, right.clone());
            (left, right)
        };
        self.persist()?;
        Ok(result)
    }

    /// Replace all regions, in memory only. Advances `next_id` past every id seen, so a later
    /// local split cannot collide.
    pub fn replace(&self, mut regions: Vec<Region>) {
        regions.sort_by(|a, b| a.start.cmp(&b.start));
        let mut g = self.state.lock().expect("registry poisoned");
        g.next_id = g.next_id.max(regions.iter().map(|r| r.id + 1).max().unwrap_or(1));
        g.regions = regions;
    }

    /// Adopt PD's region assignment and persist it: a persisting [`replace`](Self::replace).
    pub fn adopt(&self, regions: Vec<Region>) -> std::io::Result<()> {
        self.replace(regions);
        self.persist()
    }

    /// Append the region table to `out` for PD's Raft snapshot, in the on-disk encoding.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        let g = self.state.lock().expect("registry poisoned");
        out.extend_from_slice(&encode_state(&g));
    }

    /// Replace the region table from a snapshot image. `false` on a malformed one, which leaves
    /// the current table untouched.
    pub(crate) fn decode_from(&self, bytes: &[u8]) -> bool {
        match decode_state(bytes) {
            Some(state) => {
                *self.state.lock().expect("registry poisoned") = state;
                true
            }
            None => false,
        }
    }

    fn persist(&self) -> std::io::Result<()> {
        let Some(path) = &self.path else { return Ok(()) };
        let g = self.state.lock().expect("registry poisoned");
        atomic_write(path, &encode_state(&g))
    }
}

/// Compose a region id: node id in the high 32 bits, node-local counter in the low 32. Ids
/// minted on different nodes can then never collide. Only PD mints them today, as node 0.
pub fn region_id(node_id: u64, local: u64) -> u64 {
    (node_id << 32) | (local & 0xFFFF_FFFF)
}

/// A table's PD-allocated id. It prefixes every one of the table's keys.
pub type TableId = u32;

/// The built-in table that an omitted table name resolves to. Its id is fixed, so it exists on
/// every node from the start, even without a PD.
pub const DEFAULT_TABLE_ID: TableId = 0;
/// The reserved name of [`DEFAULT_TABLE_ID`]. It cannot be declared.
pub const DEFAULT_TABLE_NAME: &str = "default";

const TABLE_PREFIX_LEN: usize = 4;

/// The key prefix of table `id`: big-endian, so byte order matches numeric order.
///
/// These helpers live here because both the server (key rewriting) and PD (carving tables) depend
/// on the same region boundaries.
pub fn table_prefix(id: TableId) -> [u8; TABLE_PREFIX_LEN] {
    id.to_be_bytes()
}

/// The stored form of a key: `be32(id) ++ user_key`.
pub fn table_key(id: TableId, user_key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(TABLE_PREFIX_LEN + user_key.len());
    k.extend_from_slice(&table_prefix(id));
    k.extend_from_slice(user_key);
    k
}

/// Table `id`'s half-open key range, `[be32(id), be32(id + 1))`. The last possible table has an
/// empty end, meaning the end of the keyspace.
pub fn table_range(id: TableId) -> (Vec<u8>, Vec<u8>) {
    let start = table_prefix(id).to_vec();
    let end = match id.checked_add(1) {
        Some(next) => table_prefix(next).to_vec(),
        None => Vec::new(),
    };
    (start, end)
}

/// The table that a stored key, or a region's start key, belongs to.
///
/// A key shorter than the prefix maps to [`DEFAULT_TABLE_ID`]. The default region starts at `""` so
/// that an empty key still routes, while the default table's data starts at `be32(0)`.
pub fn table_id_of(stored: &[u8]) -> TableId {
    if stored.len() < TABLE_PREFIX_LEN {
        return DEFAULT_TABLE_ID;
    }
    let mut buf = [0u8; TABLE_PREFIX_LEN];
    buf.copy_from_slice(&stored[..TABLE_PREFIX_LEN]);
    TableId::from_be_bytes(buf)
}

/// A stored key without its table prefix: the key as the client knows it.
pub fn strip_table_prefix(stored: &[u8]) -> &[u8] {
    stored.get(TABLE_PREFIX_LEN..).unwrap_or(&[])
}

fn whole_keyspace(id: u64) -> Region {
    Region { id, start: Vec::new(), end: Vec::new(), epoch: 1 }
}

fn invalid(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, msg)
}

fn encode_state(s: &State) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&s.next_id.to_be_bytes());
    out.extend_from_slice(&(s.regions.len() as u32).to_be_bytes());
    for r in &s.regions {
        out.extend_from_slice(&r.id.to_be_bytes());
        out.extend_from_slice(&r.epoch.to_be_bytes());
        put_bytes(&mut out, &r.start);
        put_bytes(&mut out, &r.end);
    }
    out
}

fn decode_state(buf: &[u8]) -> Option<State> {
    let mut pos = 0;
    let next_id = get_u64(buf, &mut pos)?;
    let count = get_u32(buf, &mut pos)? as usize;
    let mut regions = Vec::with_capacity(count);
    for _ in 0..count {
        let id = get_u64(buf, &mut pos)?;
        let epoch = get_u64(buf, &mut pos)?;
        let start = get_bytes(buf, &mut pos)?.to_vec();
        let end = get_bytes(buf, &mut pos)?.to_vec();
        regions.push(Region { id, start, end, epoch });
    }
    Some(State { regions, next_id })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_keyspace_routes_everything() {
        let reg = RegionRegistry::in_memory();
        assert_eq!(reg.route(b"").unwrap().id, 1);
        assert_eq!(reg.route(b"anything").unwrap().id, 1);
        assert_eq!(reg.route(&[0xff; 32]).unwrap().id, 1);
    }

    #[test]
    fn split_partitions_keyspace_and_bumps_epoch() {
        let reg = RegionRegistry::in_memory();
        let (left, right) = reg.split(b"m").unwrap();

        assert_eq!(left.id, 1);
        assert_eq!(left.start, b"");
        assert_eq!(left.end, b"m");
        assert_eq!(left.epoch, 2, "split bumps the original region's epoch");
        assert_eq!(right.start, b"m");
        assert_eq!(right.end, b"");
        assert_eq!(right.epoch, 2);
        assert_ne!(right.id, left.id, "right half gets a fresh id");

        assert_eq!(reg.route(b"a").unwrap().id, left.id);
        assert_eq!(reg.route(b"m").unwrap().id, right.id, "boundary is inclusive on the right half");
        assert_eq!(reg.route(b"z").unwrap().id, right.id);

        let (l2, r2) = reg.split(b"t").unwrap();
        assert_eq!(l2.id, right.id);
        assert_eq!(l2.end, b"t");
        assert_eq!(r2.start, b"t");
        assert_eq!(reg.list().len(), 3);
    }

    #[test]
    fn split_rejects_boundary_and_outside_keys() {
        let reg = RegionRegistry::in_memory();
        reg.split(b"m").unwrap();
        // Splitting at an existing region start is rejected.
        assert!(reg.split(b"m").is_err());
        // The empty key equals the first region's start, so it cannot split.
        assert!(reg.split(b"").is_err());
    }

    #[test]
    fn a_table_owns_its_id_range_and_nothing_else() {
        let (start, end) = table_range(1);
        assert_eq!(start, vec![0, 0, 0, 1]);
        assert_eq!(end, vec![0, 0, 0, 2]);
        // Table i ends exactly where i+1 begins, so no gap can exist.
        assert_eq!(table_range(1).1, table_range(2).0);
        assert_eq!(table_range(DEFAULT_TABLE_ID).0, vec![0, 0, 0, 0]);
    }

    #[test]
    fn the_last_possible_table_runs_to_infinity() {
        let (start, end) = table_range(TableId::MAX);
        assert_eq!(start, vec![0xff; 4]);
        assert!(end.is_empty(), "no successor exists, so the range is unbounded");
    }

    #[test]
    fn a_stored_key_round_trips_through_its_table_id() {
        let stored = table_key(7, b"acct1");
        assert_eq!(stored, vec![0, 0, 0, 7, b'a', b'c', b'c', b't', b'1']);
        assert_eq!(table_id_of(&stored), 7);
        assert_eq!(strip_table_prefix(&stored), b"acct1");
    }

    #[test]
    fn a_key_shorter_than_the_prefix_belongs_to_the_default_table() {
        // The default region starts at "", so an empty key must resolve and not panic.
        assert_eq!(table_id_of(b""), DEFAULT_TABLE_ID);
        assert_eq!(table_id_of(b"\0\0\0"), DEFAULT_TABLE_ID);
        assert_eq!(strip_table_prefix(b"\0\0"), b"");
    }

    #[test]
    fn split_ids_are_node_namespaced() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let n1 = RegionRegistry::open_empty(dir1.path(), 1).unwrap();
        let n2 = RegionRegistry::open_empty(dir2.path(), 2).unwrap();
        n1.adopt(vec![Region { id: region_id(1, 1), start: vec![], end: b"m".to_vec(), epoch: 1 }])
            .unwrap();
        n2.adopt(vec![Region { id: region_id(2, 1), start: b"m".to_vec(), end: vec![], epoch: 1 }])
            .unwrap();

        let (_l1, r1) = n1.split(b"f").unwrap();
        let (_l2, r2) = n2.split(b"t").unwrap();
        assert_eq!(r1.id >> 32, 1, "node 1's new id is in node 1's namespace");
        assert_eq!(r2.id >> 32, 2, "node 2's new id is in node 2's namespace");
        assert_ne!(r1.id, r2.id, "independent splits never collide");
    }

    #[test]
    fn open_empty_starts_with_no_regions() {
        let dir = tempfile::tempdir().unwrap();
        let reg = RegionRegistry::open_empty(dir.path(), 1).unwrap();
        assert!(reg.list().is_empty(), "a fresh PD-mode node owns nothing until assigned");
        reg.adopt(vec![Region { id: 4, start: b"m".to_vec(), end: vec![], epoch: 2 }]).unwrap();
        let reloaded = RegionRegistry::open_empty(dir.path(), 1).unwrap();
        assert_eq!(reloaded.route(b"z").unwrap().id, 4, "adopted regions survive restart");
    }

    #[test]
    fn persists_and_reloads() {
        let dir = tempfile::tempdir().unwrap();
        {
            let reg = RegionRegistry::open(dir.path()).unwrap();
            reg.split(b"m").unwrap();
            reg.split(b"t").unwrap();
        }
        let reg = RegionRegistry::open(dir.path()).unwrap();
        let regions = reg.list();
        assert_eq!(regions.len(), 3);
        // The epoch must survive a reload, or a restarted node could accept a stale client's epoch.
        assert_eq!(reg.route(b"a").unwrap().epoch, 2);
        assert_eq!(reg.route(b"z").unwrap().end, b"");
    }

    #[test]
    fn replace_adopts_reported_regions() {
        let pd = RegionRegistry::empty();
        assert!(pd.route(b"k").is_none());
        pd.replace(vec![
            Region { id: 5, start: b"".to_vec(), end: b"m".to_vec(), epoch: 3 },
            Region { id: 9, start: b"m".to_vec(), end: b"".to_vec(), epoch: 3 },
        ]);
        assert_eq!(pd.route(b"a").unwrap().id, 5);
        assert_eq!(pd.route(b"z").unwrap().id, 9);
    }
}
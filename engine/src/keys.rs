//! Column families and the MVCC key/value codecs (Percolator layout).
//!
//! | CF      | key                                    | value                   |
//! |---------|----------------------------------------|-------------------------|
//! | Default | `esc(user_key) ‖ encode_ts(start_ts)`  | [`Value`] (Put/Delete)  |
//! | Write   | `esc(user_key) ‖ encode_ts(commit_ts)` | `start_ts` (u64 BE)     |
//! | Lock    | `user_key`                             | [`Lock`]                |
//!
//! Timestamps are encoded descending, so newer versions sort first (see [`crate::encoding`]).
//!
//! `esc` writes each `0x00` as `0x00 0xFF` and ends the key with `0x00 0x01`. No escaped key is a
//! prefix of another, so a key's versions are contiguous and keys sort in user-key order. Without
//! the terminator, versions of `k10` would sort among those of `k1`. A Lock key has no timestamp,
//! so it needs no terminator and already sorts the same way.

use crate::encoding::{decode_ts, encode_ts, get_length_prefixed, put_length_prefixed, TS_LEN};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Cf {
    Default = 0,
    Write = 1,
    Lock = 2,
}

impl Cf {
    #[inline]
    pub fn from_u8(v: u8) -> Option<Cf> {
        match v {
            0 => Some(Cf::Default),
            1 => Some(Cf::Write),
            2 => Some(Cf::Lock),
            _ => None,
        }
    }

    /// In id order. SSTable flush relies on it to write globally sorted keys.
    pub const ALL: [Cf; 3] = [Cf::Default, Cf::Write, Cf::Lock];
}

const ESCAPE: u8 = 0x00;
const ESCAPED_ZERO: u8 = 0xFF;
const TERMINATOR: u8 = 0x01;

/// Build a Default or Write CF key: `esc(user_key) ‖ encode_ts(ts)`.
pub fn encode_data_key(user_key: &[u8], ts: u64) -> Vec<u8> {
    let zeros = user_key.iter().filter(|b| **b == ESCAPE).count();
    let mut k = Vec::with_capacity(user_key.len() + zeros + 2 + TS_LEN);
    for &b in user_key {
        k.push(b);
        if b == ESCAPE {
            k.push(ESCAPED_ZERO);
        }
    }
    k.extend_from_slice(&[ESCAPE, TERMINATOR]);
    k.extend_from_slice(&encode_ts(ts));
    k
}

/// Split a Default or Write CF key into `(esc(user_key), ts)`. `None` if it is too short.
fn split_data_key(key: &[u8]) -> Option<(&[u8], u64)> {
    let (escaped, ts) = key.split_at(key.len().checked_sub(TS_LEN)?);
    Some((escaped, decode_ts(ts)))
}

/// The timestamp of `key` if it is a version of the same user key as `other`. Both are Default or
/// Write CF keys. Compares the escaped forms, so it does not allocate.
pub fn version_of_same_key(key: &[u8], other: &[u8]) -> Option<u64> {
    let (escaped, ts) = split_data_key(key)?;
    (escaped == split_data_key(other)?.0).then_some(ts)
}

/// Decode a Default or Write CF key into `(user_key, ts)`. `None` if it is malformed.
pub fn decode_data_key(key: &[u8]) -> Option<(Vec<u8>, u64)> {
    let (escaped, ts) = split_data_key(key)?;
    let mut rest = escaped.strip_suffix(&[ESCAPE, TERMINATOR])?.iter();
    let mut user_key = Vec::with_capacity(escaped.len());
    while let Some(&b) = rest.next() {
        if b == ESCAPE && rest.next() != Some(&ESCAPED_ZERO) {
            return None;
        }
        user_key.push(b);
    }
    Some((user_key, ts))
}

/// The smallest `cf` key that can belong to `user_key` or anything after it. It turns a range of
/// user keys into a range of `cf` keys.
pub fn lower_bound(cf: Cf, user_key: &[u8]) -> Vec<u8> {
    match cf {
        Cf::Default | Cf::Write => encode_data_key(user_key, u64::MAX),
        Cf::Lock => user_key.to_vec(),
    }
}

/// The Write CF value: the `start_ts` that locates the data in the Default CF.
#[inline]
pub fn encode_write_value(start_ts: u64) -> [u8; 8] {
    start_ts.to_be_bytes()
}

#[inline]
pub fn decode_write_value(bytes: &[u8]) -> Option<u64> {
    let arr: [u8; 8] = bytes.try_into().ok()?;
    Some(u64::from_be_bytes(arr))
}

/// A Default CF value. `Delete` is a tombstone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Put(Vec<u8>),
    Delete,
}

const VTAG_PUT: u8 = 0;
const VTAG_DELETE: u8 = 1;

impl Value {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Value::Put(v) => {
                let mut out = Vec::with_capacity(1 + v.len());
                out.push(VTAG_PUT);
                out.extend_from_slice(v);
                out
            }
            Value::Delete => vec![VTAG_DELETE],
        }
    }

    pub fn decode(bytes: &[u8]) -> Option<Value> {
        match bytes.split_first() {
            Some((&VTAG_PUT, rest)) => Some(Value::Put(rest.to_vec())),
            Some((&VTAG_DELETE, _)) => Some(Value::Delete),
            _ => None,
        }
    }

    #[inline]
    pub fn is_delete(&self) -> bool {
        matches!(self, Value::Delete)
    }

    /// The value, or `None` for a tombstone.
    #[inline]
    pub fn into_option(self) -> Option<Vec<u8>> {
        match self {
            Value::Put(v) => Some(v),
            Value::Delete => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LockKind {
    Put = 0,
    Delete = 1,
}

/// A Percolator lock, stored in the Lock CF under `user_key`.
///
/// Every lock names its transaction's `primary` key; the primary's own lock names itself. `ttl` is
/// an absolute expiry timestamp, not a duration. A reader past it may roll the lock back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lock {
    pub primary: Vec<u8>,
    pub start_ts: u64,
    pub ttl: u64,
    pub kind: LockKind,
}

impl Lock {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 8 + 8 + 4 + self.primary.len());
        out.push(self.kind as u8);
        out.extend_from_slice(&self.start_ts.to_be_bytes());
        out.extend_from_slice(&self.ttl.to_be_bytes());
        put_length_prefixed(&mut out, &self.primary);
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Lock> {
        if bytes.len() < 1 + 8 + 8 {
            return None;
        }
        let kind = match bytes[0] {
            0 => LockKind::Put,
            1 => LockKind::Delete,
            _ => return None,
        };
        let start_ts = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
        let ttl = u64::from_be_bytes(bytes[9..17].try_into().unwrap());
        let mut pos = 17;
        let primary = get_length_prefixed(bytes, &mut pos)?.to_vec();
        Some(Lock { primary, start_ts, ttl, kind })
    }

    /// Whether `this_key` is the transaction's primary.
    #[inline]
    pub fn is_primary(&self, this_key: &[u8]) -> bool {
        self.primary == this_key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_key_roundtrip() {
        let k = encode_data_key(b"account/alice", 1234);
        let (uk, ts) = decode_data_key(&k).unwrap();
        assert_eq!(uk, b"account/alice");
        assert_eq!(ts, 1234);
    }

    #[test]
    fn data_keys_sort_by_user_key_whatever_their_timestamps() {
        let sorted: [&[u8]; 9] =
            [b"", b"\x00", b"\x00\x01", b"\x00\xff", b"\x01", b"k", b"k\x00", b"k1", b"\xff"];
        for pair in sorted.windows(2) {
            assert!(encode_data_key(pair[0], 0) < encode_data_key(pair[1], u64::MAX), "{pair:?}");
        }
        for key in sorted {
            assert_eq!(decode_data_key(&encode_data_key(key, 7)), Some((key.to_vec(), 7)));
        }
    }

    #[test]
    fn decode_rejects_a_malformed_data_key() {
        assert_eq!(decode_data_key(b"short"), None);
        let ts = encode_ts(1);
        assert_eq!(decode_data_key(&[&b"no terminator"[..], &ts].concat()), None);
        assert_eq!(decode_data_key(&[&b"a\x00b\x00\x01"[..], &ts].concat()), None, "bare zero");
    }

    #[test]
    fn data_key_versions_sort_newest_first() {
        let older = encode_data_key(b"k", 5);
        let newer = encode_data_key(b"k", 9);
        assert!(newer < older, "newer version must sort before older");
    }

    #[test]
    fn value_roundtrip() {
        assert_eq!(Value::decode(&Value::Put(b"v".to_vec()).encode()), Some(Value::Put(b"v".to_vec())));
        assert_eq!(Value::decode(&Value::Delete.encode()), Some(Value::Delete));
        assert_eq!(Value::decode(&[]), None);
    }

    #[test]
    fn write_value_roundtrip() {
        assert_eq!(decode_write_value(&encode_write_value(777)), Some(777));
        assert_eq!(decode_write_value(&[1, 2, 3]), None);
    }

    #[test]
    fn lock_roundtrip() {
        let lock = Lock {
            primary: b"primary-key".to_vec(),
            start_ts: 100,
            ttl: 250,
            kind: LockKind::Put,
        };
        assert_eq!(Lock::decode(&lock.encode()), Some(lock.clone()));
        assert!(lock.is_primary(b"primary-key"));
        assert!(!lock.is_primary(b"secondary-key"));
    }

    #[test]
    fn cf_id_roundtrip() {
        for cf in Cf::ALL {
            assert_eq!(Cf::from_u8(cf as u8), Some(cf));
        }
        assert_eq!(Cf::from_u8(99), None);
    }
}

//! The replicated command model: what a Raft log entry carries.
//!
//! An entry carries the Percolator step itself, not its result. The conflict check runs at apply
//! time, and every replica reaches the same answer because all apply the same log in order.
//!
//! An empty entry (the election no-op) is not a command; the apply function skips it.

use arcux_engine::encoding::{get_length_prefixed, put_length_prefixed};
use arcux_engine::{Mutation, Value, WriteBatch};

pub enum Command {
    /// The fast path: an already committed single-key write, applied as is.
    Autocommit(WriteBatch),
    /// Percolator phase 1: conflict-check, lock and stage every mutation at `start_ts`. `primary`
    /// may live in another region.
    Prewrite { mutations: Vec<Mutation>, primary: Vec<u8>, start_ts: u64, ttl: u64 },
    /// Percolator phase 2: write the commit records and drop the locks. The leader picks
    /// `commit_ts` so every replica commits at the same timestamp.
    Commit { primary: Vec<u8>, keys: Vec<Vec<u8>>, start_ts: u64, commit_ts: u64 },
    /// Resolve locks: roll each key forward to `commit_ts`, or back if `commit_ts == 0`. Only
    /// touches locks still owned by `start_ts`, so replay is safe. Runs in the log of the keys' own
    /// region.
    Resolve { keys: Vec<Vec<u8>>, start_ts: u64, commit_ts: u64 },
}

const TAG_AUTOCOMMIT: u8 = 0;
const TAG_PREWRITE: u8 = 1;
const TAG_COMMIT: u8 = 2;
const TAG_RESOLVE: u8 = 3;

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            Command::Autocommit(batch) => {
                buf.push(TAG_AUTOCOMMIT);
                buf.extend_from_slice(&batch.encode());
            }
            Command::Prewrite { mutations, primary, start_ts, ttl } => {
                buf.push(TAG_PREWRITE);
                buf.extend_from_slice(&start_ts.to_be_bytes());
                buf.extend_from_slice(&ttl.to_be_bytes());
                put_length_prefixed(&mut buf, primary);
                buf.extend_from_slice(&(mutations.len() as u32).to_be_bytes());
                for m in mutations {
                    put_length_prefixed(&mut buf, &m.key);
                    put_length_prefixed(&mut buf, &m.value.encode());
                }
            }
            Command::Commit { primary, keys, start_ts, commit_ts } => {
                buf.push(TAG_COMMIT);
                buf.extend_from_slice(&start_ts.to_be_bytes());
                buf.extend_from_slice(&commit_ts.to_be_bytes());
                put_length_prefixed(&mut buf, primary);
                buf.extend_from_slice(&(keys.len() as u32).to_be_bytes());
                for k in keys {
                    put_length_prefixed(&mut buf, k);
                }
            }
            Command::Resolve { keys, start_ts, commit_ts } => {
                buf.push(TAG_RESOLVE);
                buf.extend_from_slice(&start_ts.to_be_bytes());
                buf.extend_from_slice(&commit_ts.to_be_bytes());
                buf.extend_from_slice(&(keys.len() as u32).to_be_bytes());
                for k in keys {
                    put_length_prefixed(&mut buf, k);
                }
            }
        }
        buf
    }

    /// Inverse of [`encode`](Self::encode); `None` on malformed input.
    pub fn decode(buf: &[u8]) -> Option<Command> {
        let (&tag, rest) = buf.split_first()?;
        let mut pos = 0;
        match tag {
            TAG_AUTOCOMMIT => Some(Command::Autocommit(WriteBatch::decode(rest)?)),
            TAG_PREWRITE => {
                let start_ts = get_u64(rest, &mut pos)?;
                let ttl = get_u64(rest, &mut pos)?;
                let primary = get_length_prefixed(rest, &mut pos)?.to_vec();
                let count = get_u32(rest, &mut pos)? as usize;
                let mut mutations = Vec::with_capacity(count);
                for _ in 0..count {
                    let key = get_length_prefixed(rest, &mut pos)?.to_vec();
                    let value = Value::decode(get_length_prefixed(rest, &mut pos)?)?;
                    mutations.push(Mutation { key, value });
                }
                Some(Command::Prewrite { mutations, primary, start_ts, ttl })
            }
            TAG_COMMIT => {
                let start_ts = get_u64(rest, &mut pos)?;
                let commit_ts = get_u64(rest, &mut pos)?;
                let primary = get_length_prefixed(rest, &mut pos)?.to_vec();
                let count = get_u32(rest, &mut pos)? as usize;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    keys.push(get_length_prefixed(rest, &mut pos)?.to_vec());
                }
                Some(Command::Commit { primary, keys, start_ts, commit_ts })
            }
            TAG_RESOLVE => {
                let start_ts = get_u64(rest, &mut pos)?;
                let commit_ts = get_u64(rest, &mut pos)?;
                let count = get_u32(rest, &mut pos)? as usize;
                let mut keys = Vec::with_capacity(count);
                for _ in 0..count {
                    keys.push(get_length_prefixed(rest, &mut pos)?.to_vec());
                }
                Some(Command::Resolve { keys, start_ts, commit_ts })
            }
            _ => None,
        }
    }
}

fn get_u64(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let end = pos.checked_add(8)?;
    let v = u64::from_be_bytes(buf.get(*pos..end)?.try_into().ok()?);
    *pos = end;
    Some(v)
}

fn get_u32(buf: &[u8], pos: &mut usize) -> Option<u32> {
    let end = pos.checked_add(4)?;
    let v = u32::from_be_bytes(buf.get(*pos..end)?.try_into().ok()?);
    *pos = end;
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arcux_engine::Cf;

    /// Compares encodings, because the engine types don't all implement `PartialEq`.
    fn assert_round_trips(cmd: Command) {
        let bytes = cmd.encode();
        let decoded = Command::decode(&bytes).expect("decode");
        assert_eq!(decoded.encode(), bytes, "command must round-trip");
    }

    #[test]
    fn autocommit_round_trips() {
        let mut b = WriteBatch::new();
        b.put(Cf::Default, b"k".to_vec(), b"v".to_vec());
        b.put(Cf::Write, b"k".to_vec(), 7u64.to_be_bytes().to_vec());
        assert_round_trips(Command::Autocommit(b));
    }

    #[test]
    fn prewrite_round_trips() {
        assert_round_trips(Command::Prewrite {
            mutations: vec![Mutation::put(b"a".to_vec(), b"1".to_vec()), Mutation::delete(b"b".to_vec())],
            primary: b"a".to_vec(),
            start_ts: 42,
            ttl: 1_000,
        });
    }

    #[test]
    fn commit_round_trips() {
        assert_round_trips(Command::Commit {
            primary: b"a".to_vec(),
            keys: vec![b"a".to_vec(), b"b".to_vec()],
            start_ts: 42,
            commit_ts: 50,
        });
    }

    #[test]
    fn resolve_round_trips() {
        assert_round_trips(Command::Resolve {
            keys: vec![b"a".to_vec(), b"item".to_vec()],
            start_ts: 42,
            commit_ts: 50,
        });
        // Rollback form.
        assert_round_trips(Command::Resolve { keys: vec![b"x".to_vec()], start_ts: 7, commit_ts: 0 });
    }

    #[test]
    fn decode_rejects_garbage() {
        assert!(Command::decode(&[]).is_none());
        assert!(Command::decode(&[9, 9, 9]).is_none()); // unknown tag
    }
}

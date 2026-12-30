//! A bloom filter over an SSTable's keys, so a lookup can skip a table that cannot hold its key.
//!
//! It never misses a key that was added. It wrongly reports an absent key as present about 1% of
//! the time, which only costs a wasted block read.
//!
//! The hash and the probe positions are part of the file format: changing either needs a new
//! SSTable magic.

use crate::encoding::TS_LEN;
use crate::keys::Cf;

const BITS_PER_KEY: usize = 10;
/// About `BITS_PER_KEY * ln 2`, which gives the fewest false positives.
const PROBES: u64 = 7;

/// The hash a key is added and looked up by.
///
/// A Write CF key is hashed without its timestamp, because readers look for any version of a user
/// key. The other CFs are read by exact key.
pub fn key_hash(cf: Cf, key: &[u8]) -> u64 {
    let key = match cf {
        Cf::Write => &key[..key.len().saturating_sub(TS_LEN)],
        Cf::Default | Cf::Lock => key,
    };
    // FNV-1a, then a mixing step so that every input bit affects the high half too.
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in [cf as u8].iter().chain(key) {
        h = (h ^ b as u64).wrapping_mul(0x0000_0100_0000_01b3);
    }
    h = (h ^ (h >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    h = (h ^ (h >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

pub struct Filter {
    bits: Vec<u8>,
}

impl Filter {
    pub fn build(hashes: &[u64]) -> Filter {
        let mut bits = vec![0u8; (hashes.len() * BITS_PER_KEY).div_ceil(8).max(8)];
        for &h in hashes {
            for i in positions(h, bits.len()) {
                bits[i / 8] |= 1 << (i % 8);
            }
        }
        Filter { bits }
    }

    /// `None` if `bits` is empty, which no filter is.
    pub fn from_bytes(bits: Vec<u8>) -> Option<Filter> {
        (!bits.is_empty()).then_some(Filter { bits })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }

    pub fn may_contain(&self, hash: u64) -> bool {
        positions(hash, self.bits.len()).all(|i| self.bits[i / 8] & (1 << (i % 8)) != 0)
    }
}

/// The bits that stand for `hash` in a filter of `len` bytes. Two halves of one hash act as two
/// hashes, which is as good as `PROBES` separate ones.
fn positions(hash: u64, len: usize) -> impl Iterator<Item = usize> {
    let (start, step) = (hash & 0xffff_ffff, (hash >> 32) | 1);
    (0..PROBES).map(move |i| ((start + i * step) % (len as u64 * 8)) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::encode_data_key;

    fn hash(i: u32) -> u64 {
        key_hash(Cf::Lock, format!("key{i}").as_bytes())
    }

    #[test]
    fn finds_every_added_key_and_few_others() {
        for n in [1, 10, 10_000] {
            let filter = Filter::build(&(0..n).map(hash).collect::<Vec<_>>());
            assert!((0..n).all(|i| filter.may_contain(hash(i))), "a key was lost among {n}");
        }
        let filter = Filter::build(&(0..10_000).map(hash).collect::<Vec<_>>());
        let wrong = (10_000..110_000).filter(|i| filter.may_contain(hash(*i))).count();
        assert!(wrong < 2_000, "{wrong} of 100000 absent keys passed; about 1% should");
    }

    #[test]
    fn only_write_keys_ignore_the_timestamp() {
        let (old, new) = (encode_data_key(b"k", 5), encode_data_key(b"k", 9));
        assert_eq!(key_hash(Cf::Write, &old), key_hash(Cf::Write, &new));
        assert_ne!(key_hash(Cf::Default, &old), key_hash(Cf::Default, &new));
        assert_ne!(key_hash(Cf::Write, &old), key_hash(Cf::Write, &encode_data_key(b"j", 5)));
    }

    /// Files on disk depend on these bytes.
    #[test]
    fn the_format_is_pinned() {
        let filter = Filter::build(&[key_hash(Cf::Lock, b"arcux")]);
        assert_eq!(filter.as_bytes(), [0, 0, 65, 16, 0, 32, 8, 130]);
    }
}

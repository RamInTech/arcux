//! SSTable writer. File layout:
//!
//! ```text
//! [data block 0] ... [data block N][index block][filter block][footer]
//! ```
//!
//! * data block: `entries ‖ crc32c`.
//! * index block: `[first_key (len-prefixed)][offset:u64][len:u32]` per data block, then a
//!   `crc32c`.
//! * filter block: the [`Filter`] bits, then their `crc32c`.
//! * footer: `[index_offset:u64][index_len:u32][magic:u64]`.
//!
//! A file with [`FOOTER_MAGIC_V1`] has no filter block.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::encoding::put_length_prefixed;
use crate::error::Result;
use crate::keys::Cf;
use crate::sstable::block::encode_entry;
use crate::sstable::filter::{key_hash, Filter};

pub const FOOTER_MAGIC_V1: u64 = 0x5353_5442_5f56_3031; // "SSTB_V01"
pub const FOOTER_MAGIC: u64 = 0x5353_5442_5f56_3032; // "SSTB_V02"
pub const FOOTER_LEN: usize = 8 + 4 + 8; // index_offset + index_len + magic
const DEFAULT_BLOCK_SIZE: usize = 4 * 1024;
/// Large, because on macOS every write call can wait for another thread's fsync.
const WRITE_BUFFER: usize = 1024 * 1024;

pub struct SstWriter {
    file: BufWriter<File>,
    offset: u64,
    block: Vec<u8>,
    cur_first_key: Option<Vec<u8>>,
    index: Vec<(Vec<u8>, u64, u32)>, // (first_key, offset, on-disk len)
    hashes: Vec<u64>,
    target_block_size: usize,
}

impl SstWriter {
    pub fn create(path: impl AsRef<Path>) -> Result<SstWriter> {
        let file = BufWriter::with_capacity(WRITE_BUFFER, File::create(path)?);
        Ok(SstWriter {
            file,
            offset: 0,
            block: Vec::with_capacity(DEFAULT_BLOCK_SIZE + 256),
            cur_first_key: None,
            index: Vec::new(),
            hashes: Vec::new(),
            target_block_size: DEFAULT_BLOCK_SIZE,
        })
    }

    /// Entries must ascend by CF and then key; this is not checked.
    pub fn add(&mut self, cf: Cf, cf_key: &[u8], value: &[u8]) -> Result<()> {
        let mut key = Vec::with_capacity(1 + cf_key.len());
        key.push(cf as u8);
        key.extend_from_slice(cf_key);

        let hash = key_hash(cf, cf_key);
        if self.hashes.last() != Some(&hash) {
            self.hashes.push(hash);
        }
        encode_entry(&mut self.block, &key, value);
        if self.cur_first_key.is_none() {
            self.cur_first_key = Some(key);
        }
        if self.block.len() >= self.target_block_size {
            self.flush_block()?;
        }
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let crc = crc32c::crc32c(&self.block);
        self.block.extend_from_slice(&crc.to_be_bytes());
        let len = self.block.len() as u32;
        self.file.write_all(&self.block)?;
        let first = self.cur_first_key.take().expect("first key set when block non-empty");
        self.index.push((first, self.offset, len));
        self.offset += len as u64;
        self.block.clear();
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        self.flush_block()?;

        let mut idx = Vec::new();
        for (first, off, len) in &self.index {
            put_length_prefixed(&mut idx, first);
            idx.extend_from_slice(&off.to_be_bytes());
            idx.extend_from_slice(&len.to_be_bytes());
        }
        let idx_crc = crc32c::crc32c(&idx);
        idx.extend_from_slice(&idx_crc.to_be_bytes());
        let index_offset = self.offset;
        let index_len = idx.len() as u32;
        self.file.write_all(&idx)?;

        let filter = Filter::build(&self.hashes);
        self.file.write_all(filter.as_bytes())?;
        self.file.write_all(&crc32c::crc32c(filter.as_bytes()).to_be_bytes())?;

        let mut footer = Vec::with_capacity(FOOTER_LEN);
        footer.extend_from_slice(&index_offset.to_be_bytes());
        footer.extend_from_slice(&index_len.to_be_bytes());
        footer.extend_from_slice(&FOOTER_MAGIC.to_be_bytes());
        self.file.write_all(&footer)?;

        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        Ok(())
    }
}

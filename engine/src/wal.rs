//! Write-ahead log: record format and replay. The group-commit committer is in [`crate::db`].
//!
//! ```text
//! [len:u32][crc32c:u32][seq:u64][payload...]
//!  \_______________/    \__________________/
//!     header (8B)         body (len bytes), covered by the crc
//! ```
//!
//! The payload is opaque here; the engine stores a [`crate::batch::WriteBatch::encode`] body.
//!
//! Replay stops at the first record that is incomplete or fails its CRC: the torn tail. A write is
//! acknowledged only after its group's fsync, so a torn tail holds only unacknowledged writes and
//! is safe to discard.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::options::FsyncMode;

/// `len(4) + crc(4)`.
const HEADER_LEN: usize = 8;
/// `seq(8)`.
const SEQ_LEN: usize = 8;

pub struct WalWriter {
    file: File,
    path: PathBuf,
    written: usize,
}

impl WalWriter {
    /// Create a segment at `path`, truncating any existing file. The caller must fsync the directory,
    /// or a power failure could lose the file along with its fsynced records.
    pub fn create(path: impl Into<PathBuf>) -> Result<WalWriter> {
        let path = path.into();
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        Ok(WalWriter { file, path, written: 0 })
    }

    /// Open a segment for append, creating it if absent. The caller must first truncate any torn
    /// tail, or replay will never reach the new records. Used to reopen a Raft log.
    pub fn open_append(path: impl Into<PathBuf>) -> Result<WalWriter> {
        let path = path.into();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let written = file.metadata()?.len() as usize;
        Ok(WalWriter { file, path, written })
    }

    pub fn append(&mut self, seq: u64, payload: &[u8]) -> Result<()> {
        let body_len = SEQ_LEN + payload.len();
        let mut frame = Vec::with_capacity(HEADER_LEN + body_len);
        frame.extend_from_slice(&(body_len as u32).to_be_bytes());
        let crc_pos = frame.len();
        frame.extend_from_slice(&[0u8; 4]);
        let body_start = frame.len();
        frame.extend_from_slice(&seq.to_be_bytes());
        frame.extend_from_slice(payload);
        let crc = crc32c::crc32c(&frame[body_start..]);
        frame[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_be_bytes());
        self.file.write_all(&frame)?;
        self.written += frame.len();
        Ok(())
    }

    /// The durability point: acknowledge a write only after this returns `Ok`.
    pub fn sync(&self, mode: FsyncMode) -> Result<()> {
        match mode {
            FsyncMode::None => Ok(()),
            FsyncMode::Fsync => Ok(self.file.sync_all()?),
            FsyncMode::FullFsync => full_fsync(&self.file),
        }
    }

    /// Segment size in bytes.
    pub fn size(&self) -> usize {
        self.written
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Reads a segment's intact records and stops at the torn tail.
pub struct WalReader {
    data: Vec<u8>,
    pos: usize,
}

impl WalReader {
    pub fn open(path: impl AsRef<Path>) -> Result<WalReader> {
        let data = std::fs::read(path.as_ref())?;
        Ok(WalReader { data, pos: 0 })
    }

    /// Offset just past the last intact record read. Once `next_record` returns `None`, this is the
    /// length to truncate the segment to.
    pub fn valid_len(&self) -> usize {
        self.pos
    }

    /// The next `(seq, payload)`, or `None` at a clean end or a torn tail.
    pub fn next_record(&mut self) -> Option<(u64, Vec<u8>)> {
        let buf = &self.data;
        let start = self.pos;
        if start + HEADER_LEN > buf.len() {
            return None;
        }
        let len = u32::from_be_bytes(buf[start..start + 4].try_into().unwrap()) as usize;
        let crc = u32::from_be_bytes(buf[start + 4..start + 8].try_into().unwrap());
        let body_start = start + HEADER_LEN;
        let body_end = body_start.checked_add(len)?;
        if body_end > buf.len() {
            return None;
        }
        let body = &buf[body_start..body_end];
        if crc32c::crc32c(body) != crc {
            return None; // torn tail
        }
        if body.len() < SEQ_LEN {
            return None;
        }
        let seq = u64::from_be_bytes(body[0..SEQ_LEN].try_into().unwrap());
        let payload = body[SEQ_LEN..].to_vec();
        self.pos = body_end;
        Some((seq, payload))
    }
}

#[cfg(target_os = "macos")]
fn full_fsync(file: &File) -> Result<()> {
    use std::os::unix::io::AsRawFd;
    let ret = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) };
    if ret == -1 {
        return Err(Error::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn full_fsync(file: &File) -> Result<()> {
    Ok(file.sync_all()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::FsyncMode;

    fn tmp() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000.wal");
        (dir, path)
    }

    #[test]
    fn record_roundtrip() {
        let (_dir, path) = tmp();
        {
            let mut w = WalWriter::create(&path).unwrap();
            w.append(1, b"alpha").unwrap();
            w.append(2, b"").unwrap();
            w.append(3, b"gamma-payload").unwrap();
            w.sync(FsyncMode::None).unwrap();
        }
        let mut r = WalReader::open(&path).unwrap();
        assert_eq!(r.next_record(), Some((1, b"alpha".to_vec())));
        assert_eq!(r.next_record(), Some((2, b"".to_vec())));
        assert_eq!(r.next_record(), Some((3, b"gamma-payload".to_vec())));
        assert_eq!(r.next_record(), None);
        assert_eq!(r.valid_len(), std::fs::metadata(&path).unwrap().len() as usize);
    }
}

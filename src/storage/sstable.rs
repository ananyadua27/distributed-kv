use std::{
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use super::Record;
use crate::{KvError, Result};

const INDEX_INTERVAL: usize = 16; // one index entry per N records

#[derive(Serialize, Deserialize)]
struct IndexEntry {
    key:    Vec<u8>,
    offset: u64,   // byte offset of the first record in this block
}

pub struct SSTableWriter {
    writer:         BufWriter<File>,
    path:           PathBuf,
    index:          Vec<IndexEntry>,
    record_count:   usize,
    current_offset: u64,
}

impl SSTableWriter {
    pub fn new(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .create(true).write(true).truncate(true)
            .open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            path: path.to_path_buf(),
            index: vec![],
            record_count: 0,
            current_offset: 0,
        })
    }

    /// Add one record. Records must be added in sorted key order.
    pub fn add(&mut self, record: &Record) -> Result<()> {
        if self.record_count % INDEX_INTERVAL == 0 {
            self.index.push(IndexEntry {
                key:    record.key.clone(),
                offset: self.current_offset,
            });
        }

        let payload = bincode::serialize(record)?;
        self.writer.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.writer.write_all(&payload)?;
        self.current_offset += 4 + payload.len() as u64;
        self.record_count   += 1;
        Ok(())
    }

    /// Finalise: write the index block and footer, then return a readable SSTable.
    pub fn finish(mut self) -> Result<SSTable> {
        let index_offset = self.current_offset;

        let index_bytes = bincode::serialize(&self.index)?;
        self.writer.write_all(&(index_bytes.len() as u32).to_le_bytes())?;
        self.writer.write_all(&index_bytes)?;
        self.writer.write_all(&index_offset.to_le_bytes())?;   // 8-byte footer
        self.writer.flush()?;

        SSTable::open(&self.path)
    }
}

pub struct SSTable {
    path:      PathBuf,
    index:     Vec<IndexEntry>,
    data_size: u64,   // byte length of the data block (= index_offset)
}

impl SSTable {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path  = path.as_ref().to_path_buf();
        let mut f = File::open(&path)?;
        let len   = f.metadata()?.len();

        if len < 8 {
            return Err(KvError::Internal("SSTable too small".into()));
        }

        // Read the 8-byte footer to locate the index.
        f.seek(SeekFrom::End(-8))?;
        let mut buf = [0u8; 8];
        f.read_exact(&mut buf)?;
        let index_offset = u64::from_le_bytes(buf);

        // Read and parse the index block.
        f.seek(SeekFrom::Start(index_offset))?;
        let mut len_buf = [0u8; 4];
        f.read_exact(&mut len_buf)?;
        let idx_len = u32::from_le_bytes(len_buf) as usize;
        let mut idx_bytes = vec![0u8; idx_len];
        f.read_exact(&mut idx_bytes)?;
        let index: Vec<IndexEntry> = bincode::deserialize(&idx_bytes)
            .map_err(|e| KvError::Internal(e.to_string()))?;

        Ok(Self { path, index, data_size: index_offset })
    }

    /// Look up a single key.
    pub fn get(&self, key: &[u8]) -> Result<Option<Record>> {
        let offset = self.block_offset_for(key);
        let mut reader = self.open_reader(offset)?;

        while let Some(r) = self.read_one(&mut reader)? {
            match r.key.as_slice().cmp(key) {
                std::cmp::Ordering::Equal   => return Ok(Some(r)),
                std::cmp::Ordering::Greater => return Ok(None),  
                std::cmp::Ordering::Less    => {}
            }
        }
        Ok(None)
    }

    /// Binary-search the sparse index to find the file offset of the data block
    /// that could contain `key`.
    fn block_offset_for(&self, key: &[u8]) -> u64 {
        if self.index.is_empty() { return 0; }
        let pos = self.index.partition_point(|e| e.key.as_slice() <= key);
        self.index[pos.saturating_sub(1)].offset
    }

    fn open_reader(&self, offset: u64) -> Result<BufReader<File>> {
        let mut f = File::open(&self.path)?;
        f.seek(SeekFrom::Start(offset))?;
        Ok(BufReader::new(f))
    }

    fn read_one(&self, reader: &mut BufReader<File>) -> Result<Option<Record>> {
        let pos = reader.stream_position()?;
        if pos >= self.data_size { return Ok(None); }

        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
            Ok(()) => {}
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf)?;
        Ok(Some(bincode::deserialize(&buf)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sst(pairs: &[(&[u8], &[u8])]) -> (SSTable, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "test_{}.sst", std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap().subsec_nanos()
        ));
        let mut w = SSTableWriter::new(&path).unwrap();
        for (k, v) in pairs {
            w.add(&Record { key: k.to_vec(), value: Some(v.to_vec()) }).unwrap();
        }
        let sst = w.finish().unwrap();
        (sst, path)
    }

    #[test]
    fn point_lookup_hit_and_miss() {
        let (sst, p) = make_sst(&[(b"apple", b"1"), (b"banana", b"2"), (b"cherry", b"3")]);
        assert_eq!(sst.get(b"banana").unwrap().unwrap().value.as_deref(), Some(b"2".as_ref()));
        assert!(sst.get(b"durian").unwrap().is_none());
        let _ = std::fs::remove_file(p);
    }
}

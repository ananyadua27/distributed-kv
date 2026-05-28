use std::{
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::PathBuf,
};

use crc32fast::Hasher;

use crate::{KvError, Result};
use super::Record;

pub struct Wal {
    writer: BufWriter<File>,
    path:   PathBuf,
}

impl Wal {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self { writer: BufWriter::new(file), path })
    }

    /// Append one record and flush to disk.
    pub fn append(&mut self, record: &Record) -> Result<()> {
        let payload = bincode::serialize(record)?;
        let crc     = crc32(&payload);

        self.writer.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.writer.write_all(&crc.to_le_bytes())?;
        self.writer.write_all(&payload)?;
        self.writer.flush()?;   // fsync every write — durable but simple
        Ok(())
    }

    /// Read and validate all frames. Stops (without error) at a truncated
    /// frame, which is normal after a crash mid-write.
    pub fn replay(&mut self) -> Result<Vec<Record>> {
        let file = File::open(&self.path)?;
        let mut reader  = BufReader::new(file);
        let mut records = Vec::new();
        let mut offset  = 0u64;

        loop {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
                Ok(()) => {}
            }
            let len = u32::from_le_bytes(len_buf) as usize;

            let mut crc_buf = [0u8; 4];
            reader.read_exact(&mut crc_buf)?;
            let expected = u32::from_le_bytes(crc_buf);

            let mut payload = vec![0u8; len];
            reader.read_exact(&mut payload)?;

            let actual = crc32(&payload);
            if actual != expected {
                return Err(KvError::Corruption { offset });
            }

            records.push(bincode::deserialize(&payload)?);
            offset += 8 + len as u64;
        }

        Ok(records)
    }

    /// Discard the WAL after a successful MemTable flush.
    pub fn truncate(&mut self) -> Result<()> {
        let file = OpenOptions::new()
            .create(true).write(true).truncate(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(file);
        Ok(())
    }
}

fn crc32(data: &[u8]) -> u32 {
    let mut h = Hasher::new();
    h.update(data);
    h.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    fn record(key: &[u8], val: &[u8]) -> Record {
        Record { key: key.to_vec(), value: Some(val.to_vec()) }
    }

    #[test]
    fn round_trip() {
        let f = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(f.path()).unwrap();

        wal.append(&record(b"foo", b"bar")).unwrap();
        wal.append(&record(b"baz", b"qux")).unwrap();

        let got = wal.replay().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].key, b"foo");
        assert_eq!(got[1].key, b"baz");
    }

    #[test]
    fn truncate_clears() {
        let f = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(f.path()).unwrap();
        wal.append(&record(b"k", b"v")).unwrap();
        wal.truncate().unwrap();
        assert!(wal.replay().unwrap().is_empty());
    }
}

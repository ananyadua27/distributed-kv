//! Small LSM-style storage engine.
//! Write path: put/delete to WAL (durable), then MemTable (fast reads).
//! Flush path: when the MemTable exceeds the size limit, write one immutable
//! sorted SSTable file.
//! Read path: MemTable first, then SSTables newest to oldest.

pub mod memtable;
pub mod sstable;
pub mod wal;

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use tokio::sync::RwLock;
use tracing::info;

use crate::{KvError, Result};
use memtable::MemTable;
use sstable::{SSTable, SSTableWriter};
use wal::Wal;

const MEMTABLE_SIZE_LIMIT: usize = 64 * 1024 * 1024; // 64 MiB

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Record {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone)]
pub struct Engine(Arc<RwLock<Inner>>);

struct Inner {
    mem:          MemTable,
    wal:          Wal,
    sstables:     Vec<Arc<SSTable>>,   // newest first
    data_dir:     PathBuf,
    next_file_id: u64,
}

impl Engine {
    /// Open (or create) an engine at `data_dir`.
    /// Replays the WAL automatically so no data is lost after a crash.
    pub async fn open(data_dir: impl AsRef<Path>) -> Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&data_dir)?;

        let mut wal = Wal::open(data_dir.join("wal.log"))?;
        let mut mem = MemTable::new();
        let replayed = wal.replay()?;
        if !replayed.is_empty() {
            info!("WAL replay: recovered {} records", replayed.len());
        }
        for r in replayed {
            mem.insert(r);
        }

        let (sstables, next_file_id) = load_sstables(&data_dir)?;

        Ok(Engine(Arc::new(RwLock::new(Inner {
            mem,
            wal,
            sstables,
            data_dir,
            next_file_id,
        }))))
    }

    /// Get the value for `key`. Returns `Err(NotFound)` if absent or deleted.
    pub async fn get(&self, key: &[u8]) -> Result<Bytes> {
        let inner = self.0.read().await;

        // 1. Check MemTable first
        if let Some(r) = inner.mem.get(key) {
            return match &r.value {
                Some(v) => Ok(Bytes::copy_from_slice(v)),
                None    => Err(KvError::NotFound),
            };
        }
        // 2. Check flushed SSTables newest to oldest.
        for sst in &inner.sstables {
            if let Some(r) = sst.get(key)? {
                return match r.value {
                    Some(v) => Ok(Bytes::from(v)),
                    None    => Err(KvError::NotFound),
                };
            }
        }
        Err(KvError::NotFound)
    }

    /// Write `key = value`.
    pub async fn put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        let mut inner = self.0.write().await;
        let record = Record { key, value: Some(value) };
        inner.wal.append(&record)?;
        inner.mem.insert(record);
        maybe_flush(&mut inner)?;
        Ok(())
    }

    /// Delete `key` by writing a tombstone.
    pub async fn delete(&self, key: Vec<u8>) -> Result<()> {
        let mut inner = self.0.write().await;
        let record = Record { key, value: None };
        inner.wal.append(&record)?;
        inner.mem.insert(record);
        maybe_flush(&mut inner)?;
        Ok(())
    }

    /// Force the MemTable to disk
    pub async fn flush(&self) -> Result<()> {
        let mut inner = self.0.write().await;
        flush_memtable(&mut inner)
    }
}

fn maybe_flush(inner: &mut Inner) -> Result<()> {
    if inner.mem.size_bytes() >= MEMTABLE_SIZE_LIMIT {
        flush_memtable(inner)?;
    }
    Ok(())
}

fn flush_memtable(inner: &mut Inner) -> Result<()> {
    if inner.mem.is_empty() {
        return Ok(());
    }
    // Write a new SSTable from the current MemTable contents.
    let id   = inner.next_file_id;
    inner.next_file_id += 1;
    let path = inner.data_dir.join(format!("sst_{:08}.sst", id));

    let mut writer = SSTableWriter::new(&path)?;
    for record in inner.mem.iter() {
        writer.add(record)?;
    }
    let sst = Arc::new(writer.finish()?);
    inner.sstables.insert(0, sst);   // newest first

    // Reset MemTable and WAL.
    inner.mem = MemTable::new();
    inner.wal.truncate()?;
    info!("Flushed MemTable to {}", path.display());
    Ok(())
}

/// Discover existing SSTable files on disk and open them.
fn load_sstables(dir: &Path) -> Result<(Vec<Arc<SSTable>>, u64)> {
    let mut sstables: Vec<(u64, Arc<SSTable>)> = vec![];
    let mut max_id = 0u64;

    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name  = entry.file_name();
        let name  = name.to_string_lossy();

        if let Some(id) = name
            .strip_prefix("sst_")
            .and_then(|n| n.strip_suffix(".sst"))
            .and_then(|n| n.parse::<u64>().ok())
        {
            let sst = SSTable::open(entry.path())?;
            max_id = max_id.max(id);
            sstables.push((id, Arc::new(sst)));
        }
    }

    // Sort newest-first (highest id first).
    sstables.sort_by(|a, b| b.0.cmp(&a.0));

    Ok((
        sstables.into_iter().map(|(_, s)| s).collect(),
        max_id + 1,
    ))
}

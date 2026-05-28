//! MemTable — the mutable, in-memory component of the storage engine.
//! Backed by a sorted `BTreeMap` so flushed SSTables are written in key order.

use std::collections::BTreeMap;

use super::Record;

pub struct MemTable {
    data: BTreeMap<Vec<u8>, Record>,
    size: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self { data: BTreeMap::new(), size: 0 }
    }

    /// Insert or overwrite a record. Returns the new approximate size.
    pub fn insert(&mut self, record: Record) -> usize {
        let entry_size = record.key.len()
            + record.value.as_deref().map_or(0, |v| v.len())
            + 64; // struct overhead estimate

        if let Some(old) = self.data.insert(record.key.clone(), record) {
            let old_size = old.key.len()
                + old.value.as_deref().map_or(0, |v| v.len())
                + 64;
            self.size = self.size.saturating_sub(old_size);
        }
        self.size += entry_size;
        self.size
    }

    pub fn get(&self, key: &[u8]) -> Option<&Record> {
        self.data.get(key)
    }

    /// Iterate all records in sorted key order (used during SSTable flush).
    pub fn iter(&self) -> impl Iterator<Item = &Record> {
        self.data.values()
    }

    pub fn size_bytes(&self) -> usize { self.size }
    pub fn is_empty(&self)  -> bool   { self.data.is_empty() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(key: &[u8], value: &[u8]) -> Record {
        Record { key: key.to_vec(), value: Some(value.to_vec()) }
    }

    fn del(key: &[u8]) -> Record {
        Record { key: key.to_vec(), value: None }
    }

    #[test]
    fn insert_and_get() {
        let mut m = MemTable::new();
        m.insert(put(b"a", b"1"));
        m.insert(put(b"b", b"2"));
        assert_eq!(m.get(b"a").unwrap().value.as_deref(), Some(b"1".as_ref()));
        assert!(m.get(b"c").is_none());
    }

    #[test]
    fn overwrite_updates_size() {
        let mut m = MemTable::new();
        let s1 = m.insert(put(b"k", b"short"));
        let s2 = m.insert(put(b"k", b"a-much-longer-value"));
        assert!(s2 > s1);
        assert_eq!(m.get(b"k").unwrap().value.as_deref(), Some(b"a-much-longer-value".as_ref()));
    }

    #[test]
    fn tombstone_overwrites_value() {
        let mut m = MemTable::new();
        m.insert(put(b"k", b"v"));
        m.insert(del(b"k"));
        assert!(m.get(b"k").unwrap().value.is_none());
    }
}

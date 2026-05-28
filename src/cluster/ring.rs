//! Consistent hash ring with virtual nodes.
use std::collections::BTreeMap;

/// Number of virtual nodes (vnodes) per physical node.
const VNODES_PER_NODE: u32 = 150;

/// A physical node in the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeInfo {
    pub id: u64,
    pub addr: String,
}
/// The ring maps `u64` tokens → `NodeInfo`.
/// Tokens are produced by hashing `"<node_id>#<vnode_index>"`.
pub struct ConsistentHashRing {
    /// token → node
    ring: BTreeMap<u64, NodeInfo>,
}

impl ConsistentHashRing {
    pub fn new() -> Self {
        Self { ring: BTreeMap::new() }
    }

    /// Add a node (and its virtual nodes) to the ring.
    pub fn add_node(&mut self, node: NodeInfo) {
        for vn in 0..VNODES_PER_NODE {
            let token = self.hash_token(node.id, vn);
            self.ring.insert(token, node.clone());
        }
    }

    /// Remove a node and all its virtual nodes.
    pub fn remove_node(&mut self, node_id: u64) {
        let tokens: Vec<u64> = (0..VNODES_PER_NODE)
            .map(|vn| self.hash_token(node_id, vn))
            .collect();
        for t in tokens {
            self.ring.remove(&t);
        }
    }

    /// Return the node responsible for `key`.
    /// Uses clockwise lookup: the first vnode token ≥ key-hash.
    pub fn get_node(&self, key: &[u8]) -> Option<&NodeInfo> {
        if self.ring.is_empty() {
            return None;
        }
        let token = self.hash_key(key);
        // Clockwise lookup.
        self.ring
            .range(token..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, node)| node)
    }

    /// Return `replica_count` distinct nodes responsible for `key`
    /// (for replication without Raft, e.g. eventual-consistency mode).
    pub fn get_replica_nodes(&self, key: &[u8], replica_count: usize) -> Vec<&NodeInfo> {
        if self.ring.is_empty() {
            return vec![];
        }
        let token = self.hash_key(key);
        let mut seen_ids = std::collections::HashSet::new();
        let mut result = vec![];

        // Walk clockwise from `token`, collecting distinct physical nodes.
        let iter = self.ring.range(token..).chain(self.ring.range(..token));
        for (_, node) in iter {
            if seen_ids.insert(node.id) {
                result.push(node);
                if result.len() == replica_count {
                    break;
                }
            }
        }
        result
    }

    /// Total number of physical nodes.
    pub fn node_count(&self) -> usize {
        let ids: std::collections::HashSet<u64> =
            self.ring.values().map(|n| n.id).collect();
        ids.len()
    }

    fn hash_token(&self, node_id: u64, vnode: u32) -> u64 {
        let s = format!("{}#{}", node_id, vnode);
        fnv1a_64(s.as_bytes())
    }

    fn hash_key(&self, key: &[u8]) -> u64 {
        fnv1a_64(key)
    }
}

impl Default for ConsistentHashRing {
    fn default() -> Self {
        Self::new()
    }
}

fn fnv1a_64(data: &[u8]) -> u64 {
    const OFFSET: u64 = 14695981039346656037;
    const PRIME: u64 = 1099511628211;
    let mut h = OFFSET;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(PRIME);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> NodeInfo {
        NodeInfo { id, addr: format!("127.0.0.1:{}", 8000 + id) }
    }

    #[test]
    fn basic_routing() {
        let mut ring = ConsistentHashRing::new();
        ring.add_node(node(1));
        ring.add_node(node(2));
        ring.add_node(node(3));

        // Every key should resolve to a node.
        for key in [b"apple".as_ref(), b"banana", b"cherry", b"date"] {
            assert!(ring.get_node(key).is_some());
        }
    }

    #[test]
    fn remove_node_reroutes() {
        let mut ring = ConsistentHashRing::new();
        ring.add_node(node(1));
        ring.add_node(node(2));

        let n = ring.get_node(b"test-key").unwrap().id;
        ring.remove_node(n);
        let n2 = ring.get_node(b"test-key").unwrap().id;
        assert_ne!(n, n2);
    }

    #[test]
    fn replica_nodes_distinct() {
        let mut ring = ConsistentHashRing::new();
        for i in 1..=5 {
            ring.add_node(node(i));
        }
        let replicas = ring.get_replica_nodes(b"hello", 3);
        assert_eq!(replicas.len(), 3);
        let ids: std::collections::HashSet<_> = replicas.iter().map(|n| n.id).collect();
        assert_eq!(ids.len(), 3); // all distinct
    }

    #[test]
    fn load_distribution() {
        let mut ring = ConsistentHashRing::new();
        for i in 1..=3 {
            ring.add_node(node(i));
        }
        let mut counts = std::collections::HashMap::new();
        for i in 0..3000u32 {
            let key = i.to_le_bytes();
            let n = ring.get_node(&key).unwrap().id;
            *counts.entry(n).or_insert(0) += 1;
        }
        for (_, &c) in &counts {
            assert!(c > 400 && c < 2000, "imbalanced: {:?}", counts);
        }
    }
}

//! Consistent hashing ring for distributing keys across cluster nodes.
//! Each physical node occupies `VNODES_PER_NODE` virtual nodes on the ring
//! (using FNV-1a hashing) to ensure even key distribution even with few nodes.

pub mod ring;

pub use ring::ConsistentHashRing;
pub use ring::NodeInfo;

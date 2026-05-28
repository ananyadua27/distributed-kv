//! Deterministic network simulator for integration testing.
//! All randomness (packet loss, delay, reorder) flows through a single seeded
//! RNG so that the same seed reproduces the same fault sequence every run.
//!
//! ## Usage in tests
//! ```rust,ignore
//! use kv::sim::{NetworkConfig, SimNetwork};
//!
//! let seed = 42;
//! let mut net = SimNetwork::new(seed, NetworkConfig::chaotic());
//! net.send(1, 2, b"hello".to_vec());
//! net.advance();   // move forward one logical tick
//! let msgs = net.drain_inbox(2);
//! ```

pub mod network;
pub use network::{NetworkConfig, NetworkStats, SimMessage, SimNetwork};

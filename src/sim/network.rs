//! Simulated network with seeded fault injection.

use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};

use rand::{Rng, SeedableRng};

/// A message in transit.
#[derive(Debug, Clone)]
pub struct SimMessage {
    pub from: u64,
    pub to: u64,
    pub payload: Vec<u8>,
    /// Logical tick at which this message is delivered.
    pub deliver_at: u64,
}

// BinaryHeap is a max-heap; we want min by deliver_at, so reverse ordering.
impl PartialEq for SimMessage {
    fn eq(&self, o: &Self) -> bool { self.deliver_at == o.deliver_at }
}
impl Eq for SimMessage {}
impl PartialOrd for SimMessage {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(o)) }
}
impl Ord for SimMessage {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering { o.deliver_at.cmp(&self.deliver_at) }
}

/// Network behaviour configuration.
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    /// Probability [0,1] of silently dropping any given message.
    pub drop_rate: f64,
    /// Probability [0,1] of adding extra delay to a message (reorder).
    pub reorder_rate: f64,
    /// Minimum delivery delay in logical ticks (≥ 1).
    pub min_delay: u64,
    /// Maximum delivery delay in logical ticks.
    pub max_delay: u64,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self { drop_rate: 0.0, reorder_rate: 0.0, min_delay: 1, max_delay: 3 }
    }
}

impl NetworkConfig {
    /// Zero faults, minimum latency 
    pub fn perfect() -> Self {
        Self { drop_rate: 0.0, reorder_rate: 0.0, min_delay: 1, max_delay: 1 }
    }
    /// Moderate faults 
    pub fn chaotic() -> Self {
        Self { drop_rate: 0.10, reorder_rate: 0.15, min_delay: 1, max_delay: 15 }
    }
    /// High drop rate for quorum and fault-tolerance tests.
    pub fn flaky() -> Self {
        Self { drop_rate: 0.30, reorder_rate: 0.20, min_delay: 1, max_delay: 30 }
    }
}

#[derive(Debug, Default, Clone)]
pub struct NetworkStats {
    pub sent: u64,
    pub dropped: u64,
    pub delivered: u64,
}

pub struct SimNetwork {
    in_flight: BinaryHeap<SimMessage>,
    crashed: HashSet<u64>,
    partitioned: HashSet<(u64, u64)>,
    inbox: HashMap<u64, VecDeque<SimMessage>>,
    pub tick: u64,
    pub seed: u64,
    pub stats: NetworkStats,
    config: NetworkConfig,
    rng: rand::rngs::StdRng,
}

impl SimNetwork {
    pub fn new(seed: u64, config: NetworkConfig) -> Self {
        Self {
            in_flight: BinaryHeap::new(),
            crashed: HashSet::new(),
            partitioned: HashSet::new(),
            inbox: HashMap::new(),
            tick: 0,
            seed,
            stats: NetworkStats::default(),
            config,
            rng: rand::rngs::StdRng::seed_from_u64(seed),
        }
    }

    /// Crash a node — messages to/from it are silently dropped.
    pub fn crash(&mut self, id: u64) { self.crashed.insert(id); }
    /// Bring a crashed node back online.
    pub fn recover(&mut self, id: u64) { self.crashed.remove(&id); }
    /// Partition `a` from `b` (bidirectional).
    pub fn partition(&mut self, a: u64, b: u64) {
        self.partitioned.insert((a.min(b), a.max(b)));
    }
    /// Heal the partition between `a` and `b`.
    pub fn heal(&mut self, a: u64, b: u64) {
        self.partitioned.remove(&(a.min(b), a.max(b)));
    }
    pub fn is_partitioned(&self, a: u64, b: u64) -> bool {
        self.partitioned.contains(&(a.min(b), a.max(b)))
    }

    /// Enqueue a message from `from` to `to`.
    pub fn send(&mut self, from: u64, to: u64, payload: Vec<u8>) {
        self.stats.sent += 1;

        if self.crashed.contains(&from) || self.crashed.contains(&to)
            || self.is_partitioned(from, to)
        {
            self.stats.dropped += 1;
            return;
        }
        if self.config.drop_rate > 0.0 && self.rng.gen::<f64>() < self.config.drop_rate {
            self.stats.dropped += 1;
            return;
        }

        let base = self.rng.gen_range(self.config.min_delay..=self.config.max_delay);
        let extra = if self.config.reorder_rate > 0.0
            && self.rng.gen::<f64>() < self.config.reorder_rate
        {
            self.rng.gen_range(1..=self.config.max_delay)
        } else {
            0
        };

        self.in_flight.push(SimMessage { from, to, payload, deliver_at: self.tick + base + extra });
    }

    /// moving ready messages into recipient inboxes.
    pub fn advance(&mut self) {
        self.tick += 1;
        while let Some(msg) = self.in_flight.peek() {
            if msg.deliver_at > self.tick { break; }
            let msg = self.in_flight.pop().unwrap();
            if !self.crashed.contains(&msg.to) {
                self.stats.delivered += 1;
                self.inbox.entry(msg.to).or_default().push_back(msg);
            }
        }
    }

    /// Drain all messages currently in `node_id`'s inbox.
    pub fn drain_inbox(&mut self, node_id: u64) -> Vec<SimMessage> {
        self.inbox.remove(&node_id).map(|q| q.into_iter().collect()).unwrap_or_default()
    }

    pub fn in_flight_count(&self) -> usize { self.in_flight.len() }

    /// Drop all in-flight and queued messages instantly.
    pub fn drop_all(&mut self) {
        self.stats.dropped += self.in_flight.len() as u64
            + self.inbox.values().map(|q| q.len()).sum::<usize>() as u64;
        self.in_flight.clear();
        self.inbox.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn perfect_delivers_all() {
        let mut net = SimNetwork::new(0, NetworkConfig::perfect());
        net.send(1, 2, b"hi".to_vec());
        net.advance();
        assert_eq!(net.drain_inbox(2).len(), 1);
        assert_eq!(net.stats.delivered, 1);
    }

    #[test]
    fn crash_drops_messages() {
        let mut net = SimNetwork::new(0, NetworkConfig::perfect());
        net.crash(2);
        net.send(1, 2, b"lost".to_vec());
        net.advance();
        assert!(net.drain_inbox(2).is_empty());
        assert_eq!(net.stats.dropped, 1);
    }

    #[test]
    fn partition_is_bidirectional() {
        let mut net = SimNetwork::new(0, NetworkConfig::perfect());
        net.partition(1, 2);
        net.send(1, 2, b"a".to_vec());
        net.send(2, 1, b"b".to_vec());
        net.advance();
        assert!(net.drain_inbox(2).is_empty());
        assert!(net.drain_inbox(1).is_empty());
    }

    #[test]
    fn heal_restores_delivery() {
        let mut net = SimNetwork::new(0, NetworkConfig::perfect());
        net.partition(1, 2);
        net.heal(1, 2);
        net.send(1, 2, b"ok".to_vec());
        net.advance();
        assert_eq!(net.drain_inbox(2).len(), 1);
    }

    #[test]
    fn same_seed_same_results() {
        let run = |seed: u64| -> u64 {
            let mut net = SimNetwork::new(seed, NetworkConfig::flaky());
            for i in 0..50u8 { net.send(1, 2, vec![i]); }
            for _ in 0..60 { net.advance(); }
            net.stats.delivered
        };
        assert_eq!(run(99), run(99), "same seed must give same delivery count");
    }
}

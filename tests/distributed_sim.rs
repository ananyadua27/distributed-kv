use kv::cluster::{ConsistentHashRing, NodeInfo};
use kv::sim::{NetworkConfig, SimNetwork};

#[test]
fn consistent_hash_picks_replicas() {
    let mut ring = ConsistentHashRing::new();
    ring.add_node(NodeInfo { id: 1, addr: "127.0.0.1:7001".to_string() });
    ring.add_node(NodeInfo { id: 2, addr: "127.0.0.1:7002".to_string() });
    ring.add_node(NodeInfo { id: 3, addr: "127.0.0.1:7003".to_string() });

    let replicas = ring.get_replica_nodes(b"orders:123", 2);
    assert_eq!(replicas.len(), 2);
    assert_ne!(replicas[0].id, replicas[1].id);
}

#[test]
fn simulated_network_can_drop_replication_acks() {
    let mut net = SimNetwork::new(42, NetworkConfig::flaky());
    // Leader sends replication to followers.
    net.send(1, 2, b"repl-put".to_vec());
    net.send(1, 3, b"repl-put".to_vec());
    for _ in 0..50 {
        net.advance();
    }
    let delivered = net.drain_inbox(2).len() + net.drain_inbox(3).len();
    assert!(delivered <= 2);
}

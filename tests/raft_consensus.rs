use distributed_kv_store::raft::{
    decode_hard_state, encode_hard_state, run_raft_consensus_audit, ClusterSim, FileRaftStorage,
    HardState, KvCommand, LogEntry, NetworkFaultConfig, RaftConfig, RaftError, RaftStorage, Role,
    Snapshot,
};
use std::{env, fs, io, process};

#[test]
fn raft_single_leader_election_and_kv_replication_converges() {
    let mut sim = ClusterSim::new(5, RaftConfig::default(), 42).expect("init sim");
    let leader = sim
        .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)
        .expect("tick")
        .expect("leader elected");

    let follower = (1..=5).find(|&id| id != leader).expect("follower");
    let err = sim
        .propose_on(
            follower,
            KvCommand::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            },
        )
        .expect_err("follower must reject client proposals");
    assert!(matches!(err, RaftError::NotLeader { .. }));

    let idx1 = sim
        .propose_on(
            leader,
            KvCommand::Put {
                key: b"alpha".to_vec(),
                value: b"1".to_vec(),
            },
        )
        .expect("propose put");
    let idx2 = sim
        .propose_on(
            leader,
            KvCommand::Put {
                key: b"beta".to_vec(),
                value: b"2".to_vec(),
            },
        )
        .expect("propose put");
    let idx3 = sim
        .propose_on(
            leader,
            KvCommand::Delete {
                key: b"alpha".to_vec(),
            },
        )
        .expect("propose delete");
    assert!(idx1 < idx2 && idx2 < idx3);

    assert!(sim
        .wait_for_convergence(idx3, 100)
        .expect("wait convergence"));
    for id in 1..=5 {
        let node = sim.node(id).expect("live node");
        assert_eq!(node.get(b"alpha"), None);
        assert_eq!(node.get(b"beta"), Some(b"2".as_slice()));
    }
    assert!(
        sim.oracle.violations.is_empty(),
        "invariant violations: {:?}",
        sim.oracle.violations
    );
}

#[test]
fn raft_partition_prevents_minority_commit_and_heals_cleanly() {
    let mut sim = ClusterSim::new(5, RaftConfig::default(), 99).expect("init sim");
    let old_leader = sim
        .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)
        .expect("tick")
        .expect("initial leader");

    let committed = sim
        .propose_on(
            old_leader,
            KvCommand::Put {
                key: b"k".to_vec(),
                value: b"v1".to_vec(),
            },
        )
        .expect("propose");
    assert!(sim.wait_for_convergence(committed, 80).expect("sync"));

    let others: Vec<u64> = (1..=5).filter(|&id| id != old_leader).collect();
    let minority = [old_leader, others[0]];
    let majority = [others[1], others[2], others[3]];
    sim.partition_groups(&[&minority, &majority]);

    let minority_idx = sim
        .propose_on(
            old_leader,
            KvCommand::Put {
                key: b"uncommitted".to_vec(),
                value: b"ghost".to_vec(),
            },
        )
        .expect("minority leader appends locally");

    let new_leader = sim
        .wait_for_leader_in(&majority, 150)
        .expect("tick")
        .expect("majority elects new leader");
    assert_ne!(new_leader, old_leader);

    let majority_idx = sim
        .propose_on(
            new_leader,
            KvCommand::Put {
                key: b"k".to_vec(),
                value: b"v2".to_vec(),
            },
        )
        .expect("majority commits");
    assert!(sim
        .wait_for_applied(new_leader, majority_idx, 100)
        .expect("apply"));

    // Minority entry must never have committed during isolation.
    assert!(sim.node(old_leader).expect("old").commit_index() < minority_idx);

    // Heal partition and verify old_leader steps down and converges to majority state.
    sim.heal_all();
    assert!(sim
        .wait_for_convergence(majority_idx, 150)
        .expect("converge after heal"));
    assert_eq!(sim.node(old_leader).expect("old").role(), Role::Follower);
    for id in 1..=5 {
        let node = sim.node(id).expect("node");
        assert_eq!(node.get(b"k"), Some(b"v2".as_slice()));
        assert_eq!(node.get(b"uncommitted"), None);
    }
    assert!(sim.oracle.violations.is_empty());
}

#[test]
fn raft_enforces_figure8_stale_term_commit_rule() {
    let cfg = RaftConfig {
        append_noop_on_election: false,
        ..RaftConfig::default()
    };
    let mut sim = ClusterSim::new(5, cfg, 777).expect("init sim");
    let leader1 = sim
        .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)
        .expect("tick")
        .expect("leader1");
    let others: Vec<u64> = (1..=5).filter(|&id| id != leader1).collect();

    // Crash 3 followers so leader1 replicates old_idx to only 1 follower (2/5 total).
    for &id in &others[1..] {
        sim.crash_node(id);
    }
    let old_idx = sim
        .propose_on(
            leader1,
            KvCommand::Put {
                key: b"fig8".to_vec(),
                value: b"from-old-term".to_vec(),
            },
        )
        .expect("propose");
    sim.run_ticks(15).expect("replicate to 1 follower");
    assert_eq!(sim.node(leader1).expect("l1").commit_index(), 0);
    assert_eq!(sim.node(others[0]).expect("f").last_log_index(), old_idx);

    // Crash leader1 and restart the 3 followers; trigger election on others[0] so it wins
    // term2+ and replicates the term-1 entry to a majority (Raft Figure 8 step (c)).
    sim.crash_node(leader1);
    for &id in &others[1..] {
        sim.restart_node(id).expect("restart follower");
    }
    sim.trigger_election_on(others[0])
        .expect("trigger election on up-to-date follower");
    let leader2 = sim
        .wait_for_leader_in(&[others[0]], 100)
        .expect("tick")
        .expect("leader2 elected");
    assert_eq!(leader2, others[0]);
    sim.run_ticks(25)
        .expect("replicate old-term entry to majority");

    // Verify old_idx is replicated on a majority (4/5) yet MUST NOT commit yet (Figure 8)!
    let replicated = others
        .iter()
        .filter(|&&id| sim.node(id).is_some_and(|n| n.last_log_index() >= old_idx))
        .count();
    assert!(replicated >= 3, "expected majority replication of old_idx");
    assert_eq!(sim.node(leader2).expect("l2").commit_index(), 0);

    // Proposing a current-term entry safely commits both old_idx and new_idx.
    let anchor_idx = sim
        .propose_on(
            leader2,
            KvCommand::Put {
                key: b"anchor".to_vec(),
                value: b"current-term".to_vec(),
            },
        )
        .expect("anchor");
    assert!(sim
        .wait_for_applied(leader2, anchor_idx, 80)
        .expect("commit anchor"));
    assert_eq!(
        sim.node(leader2).expect("l2").get(b"fig8"),
        Some(b"from-old-term".as_slice())
    );
    assert!(sim.oracle.violations.is_empty());
}

#[test]
fn raft_survives_lossy_reordering_network_and_node_restarts() {
    let mut sim = ClusterSim::new(5, RaftConfig::default(), 20261227).expect("init sim");
    sim.set_network_faults(NetworkFaultConfig {
        drop_rate_ppm: 150_000,
        duplicate_rate_ppm: 60_000,
        min_delay_ticks: 1,
        max_delay_ticks: 4,
    });

    let mut committed_count = 0usize;
    let mut last_idx = 0;
    let mut crashed_leader = None;

    for t in 0..450u64 {
        sim.step().expect("step");
        if committed_count < 25 && t % 10 == 0 {
            if let Some(leader) = sim.current_leader() {
                if let Ok(idx) = sim.propose_on(
                    leader,
                    KvCommand::Put {
                        key: format!("k{committed_count}").into_bytes(),
                        value: format!("v{committed_count}").into_bytes(),
                    },
                ) {
                    last_idx = idx;
                    committed_count += 1;
                }
            }
        }
        if committed_count == 12 && crashed_leader.is_none() {
            if let Some(leader) = sim.current_leader() {
                sim.crash_node(leader);
                crashed_leader = Some(leader);
            }
        }
        if t == 280 {
            if let Some(id) = crashed_leader {
                sim.restart_node(id).expect("restart");
            }
        }
    }

    sim.set_network_faults(NetworkFaultConfig::default());
    assert!(sim
        .wait_for_convergence(last_idx, 200)
        .expect("final convergence"));
    assert_eq!(committed_count, 25);
    assert!(sim.oracle.violations.is_empty());
}

#[test]
fn file_raft_storage_persists_atomically_and_rejects_bitflips() {
    let dir = env::temp_dir().join(format!("kv-raft-storage-test-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("mkdir");
    let path = dir.join("raft.state");

    let state = HardState {
        current_term: 11,
        voted_for: Some(2),
        snapshot: Snapshot::default(),
        log: vec![
            LogEntry {
                term: 1,
                index: 1,
                command: KvCommand::Noop,
            },
            LogEntry {
                term: 11,
                index: 2,
                command: KvCommand::Put {
                    key: b"key".to_vec(),
                    value: vec![0, 1, 2, 255],
                },
            },
        ],
    };

    let encoded = encode_hard_state(&state).expect("encode");
    assert_eq!(decode_hard_state(&encoded).expect("decode"), state);

    let mut storage = FileRaftStorage::new(&path);
    storage.save(&state).expect("save");
    assert_eq!(storage.load().expect("reload"), state);

    // Every single bit flip in the persisted image must fail closed with InvalidData.
    let raw = fs::read(&path).expect("read");
    for offset in 0..raw.len() {
        let mut corrupted = raw.clone();
        corrupted[offset] ^= 0x80;
        let err = decode_hard_state(&corrupted).expect_err("bitflip must fail closed");
        assert_eq!(
            err.kind(),
            io::ErrorKind::InvalidData,
            "offset {offset} failed with unexpected kind"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn raft_consensus_audit_passes_all_scenarios_with_zero_violations() {
    let report = run_raft_consensus_audit(20261227).expect("audit");
    assert!(report.all_passed, "report json:\n{}", report.to_json());
    assert!(report.disk_persistence_verified);
    assert!(report.disk_bitflip_rejected);
    assert_eq!(report.total_invariant_violations, 0);
    assert_eq!(report.scenarios.len(), 6);
    assert!(report.total_invariant_checks >= 600);
}

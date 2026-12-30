use distributed_kv_store::{
    cluster::{
        run_cluster_ycsb_benchmark, ClusterError, ClusterNodeConfig, LocalTcpCluster,
        DEFAULT_MAX_RAFT_RPC_BYTES,
    },
    linearizability::{verify_linearizability, ClientOp, ClientResult, HistoryEvent},
    raft::RaftConfig,
};
use std::{
    env, fs, process,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

fn test_cluster_config(chunk_bytes: usize, threshold: Option<usize>) -> ClusterNodeConfig {
    ClusterNodeConfig {
        tick_interval: Duration::from_millis(12),
        rpc_timeout: Duration::from_millis(200),
        max_rpc_bytes: DEFAULT_MAX_RAFT_RPC_BYTES,
        raft_config: RaftConfig {
            election_timeout_min_ticks: 10,
            election_timeout_max_ticks: 22,
            heartbeat_interval_ticks: 3,
            max_entries_per_append: 64,
            append_noop_on_election: true,
            snapshot_chunk_bytes: chunk_bytes,
            snapshot_threshold_entries: threshold,
        },
    }
}

#[test]
fn tcp_cluster_elects_leader_replicates_and_enforces_not_leader() {
    let dir = env::temp_dir().join(format!("kv-tcp-cluster-basic-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);

    let cluster = LocalTcpCluster::start(3, &dir, test_cluster_config(4096, None), 101)
        .expect("start cluster");
    let leader = cluster
        .wait_for_leader(Duration::from_secs(5))
        .expect("leader elected");

    let follower = cluster
        .live_node_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower");
    let err = cluster
        .node(follower)
        .expect("follower node")
        .put(b"k".to_vec(), b"v".to_vec(), Duration::from_secs(2))
        .expect_err("follower must reject direct put");
    assert!(matches!(err, ClusterError::NotLeader { .. }));

    let idx1 = cluster
        .put(b"alpha".to_vec(), b"one".to_vec(), Duration::from_secs(5))
        .expect("put alpha");
    let idx2 = cluster
        .put(b"beta".to_vec(), b"two".to_vec(), Duration::from_secs(5))
        .expect("put beta");
    let idx3 = cluster
        .delete(b"alpha".to_vec(), Duration::from_secs(5))
        .expect("delete alpha");
    assert!(idx1 < idx2 && idx2 < idx3);

    assert_eq!(
        cluster
            .get_linearizable(b"alpha", Duration::from_secs(5))
            .expect("get alpha"),
        None
    );
    assert_eq!(
        cluster
            .get_linearizable(b"beta", Duration::from_secs(5))
            .expect("get beta"),
        Some(b"two".to_vec())
    );

    assert!(cluster.wait_for_all_applied(idx3, Duration::from_secs(5)));
    for id in 1..=3 {
        let node = cluster.node(id).expect("node");
        assert_eq!(node.get_local_stale(b"alpha"), None);
        assert_eq!(node.get_local_stale(b"beta"), Some(b"two".to_vec()));
    }

    cluster.shutdown_all();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tcp_cluster_survives_leader_crash_failover_and_disk_restart() {
    let dir = env::temp_dir().join(format!("kv-tcp-cluster-failover-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);

    let mut cluster = LocalTcpCluster::start(3, &dir, test_cluster_config(4096, None), 202)
        .expect("start cluster");
    let leader1 = cluster
        .wait_for_leader(Duration::from_secs(5))
        .expect("initial leader");

    let mut idx = 0;
    for i in 0..8u32 {
        idx = cluster
            .put(
                format!("before:{i}").into_bytes(),
                format!("v1:{i}").into_bytes(),
                Duration::from_secs(5),
            )
            .expect("put before crash");
    }
    assert!(cluster.wait_for_all_applied(idx, Duration::from_secs(5)));

    // Crash the active leader while keeping its DKVR v2 file on disk.
    assert!(cluster.stop_node(leader1));
    let leader2 = cluster
        .wait_for_leader(Duration::from_secs(5))
        .expect("failover leader elected");
    assert_ne!(leader1, leader2);

    // Commit more writes on the new leader.
    for i in 0..8u32 {
        idx = cluster
            .put(
                format!("after:{i}").into_bytes(),
                format!("v2:{i}").into_bytes(),
                Duration::from_secs(5),
            )
            .expect("put after failover");
    }

    // Restart the crashed leader from disk and confirm it catches up over TCP.
    cluster.restart_node(leader1).expect("restart old leader");
    assert!(cluster.wait_for_all_applied(idx, Duration::from_secs(5)));

    let old_node = cluster.node(leader1).expect("restarted node");
    assert_eq!(old_node.status().kv_len, 16);
    assert_eq!(
        old_node.get_local_stale(b"before:0"),
        Some(b"v1:0".to_vec())
    );
    assert_eq!(old_node.get_local_stale(b"after:7"), Some(b"v2:7".to_vec()));

    cluster.shutdown_all();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tcp_cluster_streams_multi_chunk_install_snapshot_to_lagged_follower() {
    let dir = env::temp_dir().join(format!("kv-tcp-cluster-snap-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);

    let mut cluster = LocalTcpCluster::start(3, &dir, test_cluster_config(192, Some(12)), 303)
        .expect("start cluster");
    let leader = cluster
        .wait_for_leader(Duration::from_secs(5))
        .expect("leader");
    let follower = cluster
        .live_node_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("follower");

    // Stop follower and wipe its local Raft state so restart must stream a full snapshot.
    cluster.stop_node(follower);
    let _ = fs::remove_file(cluster.storage_path(follower));

    let mut last_idx = 0;
    for i in 0..24u32 {
        last_idx = cluster
            .put(
                format!("snap-key:{i:02}").into_bytes(),
                format!("snapshot-payload-value-{i:04}-padding").into_bytes(),
                Duration::from_secs(5),
            )
            .expect("put while follower down");
    }

    let leader_node = cluster.node(leader).expect("leader");
    let _ = leader_node.compact_snapshot().expect("compact snapshot");
    assert!(leader_node.status().snapshot_index >= last_idx);

    cluster.restart_node(follower).expect("restart follower");
    assert!(cluster.wait_for_all_applied(last_idx, Duration::from_secs(5)));

    let f_node = cluster.node(follower).expect("follower after catchup");
    assert!(
        f_node.status().snapshots_installed >= 1,
        "expected TCP InstallSnapshot transfer, got {:?}",
        f_node.status()
    );
    assert_eq!(f_node.status().kv_len, 24);
    assert_eq!(
        f_node.get_local_stale(b"snap-key:23"),
        Some(b"snapshot-payload-value-0023-padding".to_vec())
    );

    cluster.shutdown_all();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tcp_cluster_concurrent_history_is_strictly_linearizable_across_failover() {
    let dir = env::temp_dir().join(format!("kv-tcp-cluster-lin-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);

    let cluster = Arc::new(Mutex::new(
        LocalTcpCluster::start(3, &dir, test_cluster_config(4096, None), 404)
            .expect("start cluster"),
    ));
    let initial_leader = {
        let guard = cluster.lock().expect("lock");
        guard
            .wait_for_leader(Duration::from_secs(5))
            .expect("initial leader")
    };

    // Perform concurrent operations across 4 clients over a small 4-key hot spot
    // while triggering a live leader stop mid-workload.
    let epoch = Instant::now();
    let op_id_gen = Arc::new(AtomicUsize::new(1));
    let history: Arc<Mutex<Vec<HistoryEvent>>> = Arc::new(Mutex::new(Vec::new()));

    // Keep direct Arc-free access via a shared read-only snapshot of live nodes for operations
    // during Phase 1, then stop leader, then Phase 2, plus concurrent workers within each phase.
    {
        let guard = cluster.lock().expect("lock");
        let cluster_ref = &*guard;
        thread::scope(|s| {
            for cid in 0..4usize {
                let hist = Arc::clone(&history);
                let id_gen = Arc::clone(&op_id_gen);
                s.spawn(move || {
                    for step in 0..12usize {
                        let key = format!("hot:{}", (cid + step) % 4).into_bytes();
                        let op_id = id_gen.fetch_add(1, Ordering::Relaxed);
                        let invoke_ns = epoch.elapsed().as_nanos() as u64;
                        let (op, res) = match step % 3 {
                            0 => {
                                let val = format!("c{cid}:s{step}").into_bytes();
                                cluster_ref
                                    .put(key.clone(), val.clone(), Duration::from_secs(5))
                                    .expect("put");
                                (ClientOp::Put { key, value: val }, ClientResult::Ok)
                            }
                            1 => {
                                let observed = cluster_ref
                                    .get_linearizable(&key, Duration::from_secs(5))
                                    .expect("get");
                                (ClientOp::Get { key }, ClientResult::Value(observed))
                            }
                            _ => {
                                cluster_ref
                                    .delete(key.clone(), Duration::from_secs(5))
                                    .expect("delete");
                                (ClientOp::Delete { key }, ClientResult::Ok)
                            }
                        };
                        let complete_ns = epoch.elapsed().as_nanos() as u64;
                        hist.lock().expect("hist").push(HistoryEvent {
                            op_id,
                            client_id: cid + 1,
                            invoke_ns,
                            complete_ns,
                            op,
                            result: res,
                        });
                    }
                });
            }
        });
    }

    // Trigger real TCP leader failover.
    {
        let mut guard = cluster.lock().expect("lock");
        assert!(guard.stop_node(initial_leader));
        let new_leader = guard
            .wait_for_leader(Duration::from_secs(5))
            .expect("new leader after failover");
        assert_ne!(new_leader, initial_leader);
    }

    // Phase 2 concurrent linearizable reads & writes on the surviving majority.
    {
        let guard = cluster.lock().expect("lock");
        let cluster_ref = &*guard;
        thread::scope(|s| {
            for cid in 0..4usize {
                let hist = Arc::clone(&history);
                let id_gen = Arc::clone(&op_id_gen);
                s.spawn(move || {
                    for step in 0..10usize {
                        let key = format!("hot:{}", (cid * 3 + step) % 4).into_bytes();
                        let op_id = id_gen.fetch_add(1, Ordering::Relaxed);
                        let invoke_ns = epoch.elapsed().as_nanos() as u64;
                        let (op, res) = if step % 2 == 0 {
                            let observed = cluster_ref
                                .get_linearizable(&key, Duration::from_secs(5))
                                .expect("post-failover get");
                            (ClientOp::Get { key }, ClientResult::Value(observed))
                        } else {
                            let val = format!("p2:c{cid}:s{step}").into_bytes();
                            cluster_ref
                                .put(key.clone(), val.clone(), Duration::from_secs(5))
                                .expect("post-failover put");
                            (ClientOp::Put { key, value: val }, ClientResult::Ok)
                        };
                        let complete_ns = epoch.elapsed().as_nanos() as u64;
                        hist.lock().expect("hist").push(HistoryEvent {
                            op_id,
                            client_id: cid + 1,
                            invoke_ns,
                            complete_ns,
                            op,
                            result: res,
                        });
                    }
                });
            }
        });
    }

    let recorded = history.lock().expect("hist").clone();
    let check = verify_linearizability(&recorded);
    assert!(check.linearizable, "{}", check.detail);
    assert_eq!(check.total_ops, 4 * 12 + 4 * 10);
    assert_eq!(check.keys_checked, 4);

    let owned = Arc::try_unwrap(cluster)
        .ok()
        .expect("unique cluster")
        .into_inner()
        .expect("lock");
    owned.shutdown_all();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cluster_ycsb_benchmark_passes_linearizability_and_snapshot_catchup() {
    let report = run_cluster_ycsb_benchmark(40, 4, 20261229).expect("cluster ycsb bench");
    assert!(report.all_passed, "report:\n{}", report.to_json());
    assert!(report.linearizability_verified);
    assert!(report.snapshot_catchup.passed);
    assert_eq!(report.workloads.len(), 3);
}

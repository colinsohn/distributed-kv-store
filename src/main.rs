use distributed_kv_store::{
    cluster::run_cluster_ycsb_benchmark,
    fault_injection::run_fault_injection_suite,
    protocol::DEFAULT_MAX_FRAME_BYTES,
    raft::run_raft_consensus_audit,
    server::{KvClient, KvServer, ServerConfig},
    Store,
};
use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    process,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

fn run_demo() -> io::Result<()> {
    let dir = env::temp_dir().join(format!("kv-demo-{}", process::id()));
    fs::create_dir_all(&dir)?;
    let wal_path = dir.join("demo.wal");

    let result = (|| -> io::Result<()> {
        {
            let mut store = Store::open(&wal_path)?;
            store.put(b"course:cs118", b"computer-networks")?;
            store.put(b"course:cs111", b"operating-systems-v1")?;
            store.put(b"course:cs111", b"operating-systems-v2")?;
            store.put(b"temp:scratch", b"ephemeral")?;
            let deleted = store.delete(b"temp:scratch")?;
            println!(
                "step 1 (CRC32 binary v2 writes): format={:?} entries={} wal_bytes={} deleted_scratch={}",
                store.format(),
                store.len(),
                store.wal_len()?,
                deleted
            );
        }

        // Simulate an interrupted binary write leaving an incomplete trailing frame header.
        {
            let mut raw = OpenOptions::new().append(true).open(&wal_path)?;
            raw.write_all(&[1u8, 4, 0, 0, 0, 8, 0, 0, 0, b't', b'o', b'r'])?;
            raw.sync_data()?;
        }

        {
            let mut recovered = Store::open(&wal_path)?;
            let cs111 = String::from_utf8_lossy(recovered.get(b"course:cs111").unwrap_or_default());
            let torn_present = recovered.get(b"torn").is_some();
            println!(
                "step 2 (after torn-tail recovery): entries={} cs111={} torn_present={}",
                recovered.len(),
                cs111,
                torn_present
            );
            for i in 0..20u32 {
                recovered.put(
                    b"course:cs131",
                    format!("programming-languages-v{i}").as_bytes(),
                )?;
            }
            let stats = recovered.compact()?;
            println!(
                "step 3 (atomic snapshot compaction): live_entries={} bytes_before={} bytes_after={}",
                stats.live_entries, stats.bytes_before, stats.bytes_after
            );
        }

        {
            let store = Store::open(&wal_path)?;
            let handle = KvServer::start(
                "127.0.0.1:0".parse().expect("loopback addr"),
                store,
                ServerConfig::default(),
            )?;
            let mut client = KvClient::connect(handle.local_addr())?;
            client.ping().map_err(io::Error::other)?;
            client
                .put(b"course:cs130", b"software-engineering")
                .map_err(io::Error::other)?;
            let cs130 = client
                .get(b"course:cs130")
                .map_err(io::Error::other)?
                .unwrap_or_default();
            let stats = client.stats().map_err(io::Error::other)?;
            println!(
                "step 4 (framed TCP DKVP v1): addr={} cs130={} live_entries={} total_requests={}",
                handle.local_addr(),
                String::from_utf8_lossy(&cs130),
                stats.live_entries,
                stats.total_requests
            );
            drop(client);
            handle.shutdown();
        }

        {
            let reopened = Store::open(&wal_path)?;
            let cs130 = String::from_utf8_lossy(reopened.get(b"course:cs130").unwrap_or_default());
            println!(
                "step 5 (post-shutdown cold replay): entries={} cs130={}",
                reopened.len(),
                cs130
            );
        }
        Ok(())
    })();

    let _ = fs::remove_dir_all(&dir);
    result
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn run_bench(ops: usize, report_path: Option<PathBuf>) -> io::Result<()> {
    let dir = env::temp_dir().join(format!("kv-bench-{}", process::id()));
    fs::create_dir_all(&dir)?;
    let wal_path = dir.join("bench.wal");
    let unique_keys = (ops / 5).max(1);

    let result = (|| -> io::Result<()> {
        let mut latencies_us = Vec::with_capacity(ops);
        let value = vec![b'v'; 128];

        let put_start = Instant::now();
        let (compaction_stats, compact_ms) = {
            let mut store = Store::open(&wal_path)?;
            for i in 0..ops {
                let key = format!("key:{:06}", i % unique_keys);
                let t0 = Instant::now();
                store.put(key.as_bytes(), &value)?;
                latencies_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
            }
            let c0 = Instant::now();
            let stats = store.compact()?;
            let c_ms = c0.elapsed().as_secs_f64() * 1000.0;
            (stats, c_ms)
        };
        let put_secs = put_start.elapsed().as_secs_f64();

        let replay_start = Instant::now();
        let reopened = Store::open(&wal_path)?;
        let replay_ms = replay_start.elapsed().as_secs_f64() * 1000.0;
        let recovered_entries = reopened.len();
        drop(reopened);

        latencies_us.sort_by(|a, b| a.total_cmp(b));
        let p50 = percentile(&latencies_us, 0.50);
        let p95 = percentile(&latencies_us, 0.95);
        let p99 = percentile(&latencies_us, 0.99);
        let ops_per_sec = ops as f64 / put_secs.max(1e-9);
        let ratio =
            compaction_stats.bytes_before as f64 / compaction_stats.bytes_after.max(1) as f64;

        let json = format!(
            "{{\n  \"benchmark\": \"distributed-kv-store-local-wal-v2\",\n  \"ops\": {ops},\n  \"unique_keys\": {unique_keys},\n  \"value_bytes\": 128,\n  \"sync_mode\": \"fsync_per_write\",\n  \"wal_format\": \"BinaryV2_CRC32\",\n  \"put_wall_seconds\": {put_secs:.6},\n  \"put_ops_per_sec\": {ops_per_sec:.2},\n  \"put_p50_us\": {p50:.2},\n  \"put_p95_us\": {p95:.2},\n  \"put_p99_us\": {p99:.2},\n  \"compaction\": {{\n    \"live_entries\": {},\n    \"bytes_before\": {},\n    \"bytes_after\": {},\n    \"space_reduction_ratio\": {ratio:.2},\n    \"wall_ms\": {compact_ms:.3}\n  }},\n  \"cold_replay\": {{\n    \"recovered_entries\": {recovered_entries},\n    \"wall_ms\": {replay_ms:.3}\n  }},\n  \"scope\": \"local single-writer durable fsync-per-write storage engine; not network or replicated throughput\"\n}}\n",
            compaction_stats.live_entries,
            compaction_stats.bytes_before,
            compaction_stats.bytes_after,
        );

        if let Some(path) = report_path {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            fs::write(&path, &json)?;
        }
        print!("{json}");
        Ok(())
    })();

    let _ = fs::remove_dir_all(&dir);
    result
}

fn run_net_bench(
    write_ops: usize,
    read_ops: usize,
    clients: usize,
    report_path: Option<PathBuf>,
) -> io::Result<()> {
    let dir = env::temp_dir().join(format!("kv-net-bench-{}", process::id()));
    fs::create_dir_all(&dir)?;
    let wal_path = dir.join("net_bench.wal");

    let result = (|| -> io::Result<()> {
        let store = Store::open(&wal_path)?;
        let config = ServerConfig {
            max_connections: clients.max(4) * 2,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            read_timeout: Some(Duration::from_secs(30)),
            write_timeout: Some(Duration::from_secs(30)),
        };
        let handle = KvServer::start("127.0.0.1:0".parse().expect("loopback"), store, config)?;
        let addr = handle.local_addr();

        // Phase 1: concurrent durable TCP PUTs across `clients` persistent connections.
        let barrier = Arc::new(Barrier::new(clients));
        let writes_per_client = (write_ops / clients).max(1);
        let total_writes = writes_per_client * clients;
        let write_start = Instant::now();
        let mut write_handles = Vec::with_capacity(clients);
        for cid in 0..clients {
            let b = Arc::clone(&barrier);
            write_handles.push(thread::spawn(move || -> io::Result<Vec<f64>> {
                let mut client = KvClient::connect(addr)?;
                let value = vec![b'x'; 128];
                let mut lats = Vec::with_capacity(writes_per_client);
                b.wait();
                for i in 0..writes_per_client {
                    let key = format!("c{cid:02}:k{i:06}");
                    let t0 = Instant::now();
                    client
                        .put(key.as_bytes(), &value)
                        .map_err(io::Error::other)?;
                    lats.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                }
                Ok(lats)
            }));
        }
        let mut write_lats = Vec::with_capacity(total_writes);
        for h in write_handles {
            let lats = h
                .join()
                .map_err(|_| io::Error::other("write benchmark worker panicked"))??;
            write_lats.extend(lats);
        }
        let write_secs = write_start.elapsed().as_secs_f64();

        // Phase 2: concurrent TCP GETs across `clients` persistent connections (RwLock read path).
        let read_barrier = Arc::new(Barrier::new(clients));
        let reads_per_client = (read_ops / clients).max(1);
        let total_reads = reads_per_client * clients;
        let read_start = Instant::now();
        let mut read_handles = Vec::with_capacity(clients);
        for cid in 0..clients {
            let b = Arc::clone(&read_barrier);
            read_handles.push(thread::spawn(move || -> io::Result<Vec<f64>> {
                let mut client = KvClient::connect(addr)?;
                let mut lats = Vec::with_capacity(reads_per_client);
                b.wait();
                for i in 0..reads_per_client {
                    let key = format!("c{cid:02}:k{:06}", i % writes_per_client);
                    let t0 = Instant::now();
                    let val = client.get(key.as_bytes()).map_err(io::Error::other)?;
                    if val.as_deref() != Some(&[b'x'; 128][..]) {
                        return Err(io::Error::other("read-your-writes verification failed"));
                    }
                    lats.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                }
                Ok(lats)
            }));
        }
        let mut read_lats = Vec::with_capacity(total_reads);
        for h in read_handles {
            let lats = h
                .join()
                .map_err(|_| io::Error::other("read benchmark worker panicked"))??;
            read_lats.extend(lats);
        }
        let read_secs = read_start.elapsed().as_secs_f64();

        let server_stats = handle.stats()?;
        handle.shutdown();

        // Verify cold replay after graceful shutdown recovers every written key.
        let reopened = Store::open(&wal_path)?;
        if reopened.len() != total_writes {
            return Err(io::Error::other(format!(
                "cold replay entry mismatch: expected {total_writes}, got {}",
                reopened.len()
            )));
        }
        drop(reopened);

        write_lats.sort_by(|a, b| a.total_cmp(b));
        read_lats.sort_by(|a, b| a.total_cmp(b));

        let write_ops_sec = total_writes as f64 / write_secs.max(1e-9);
        let read_ops_sec = total_reads as f64 / read_secs.max(1e-9);

        let json = format!(
            "{{\n  \"benchmark\": \"distributed-kv-store-loopback-tcp-dkvp-v1\",\n  \"protocol\": \"DKVP_v1_binary_framed_tcp\",\n  \"clients\": {clients},\n  \"value_bytes\": 128,\n  \"sync_mode\": \"fsync_per_write\",\n  \"writes\": {{\n    \"ops\": {total_writes},\n    \"wall_seconds\": {write_secs:.6},\n    \"ops_per_sec\": {write_ops_sec:.2},\n    \"p50_us\": {:.2},\n    \"p95_us\": {:.2},\n    \"p99_us\": {:.2}\n  }},\n  \"reads\": {{\n    \"ops\": {total_reads},\n    \"wall_seconds\": {read_secs:.6},\n    \"ops_per_sec\": {read_ops_sec:.2},\n    \"p50_us\": {:.2},\n    \"p95_us\": {:.2},\n    \"p99_us\": {:.2}\n  }},\n  \"server_stats\": {{\n    \"live_entries\": {},\n    \"wal_bytes\": {},\n    \"total_requests\": {},\n    \"rejected_connections\": {}\n  }},\n  \"cold_replay_verified_entries\": {total_writes},\n  \"scope\": \"single-node loopback TCP framed protocol over durable fsync-per-write WAL; not multi-node replicated throughput\"\n}}\n",
            percentile(&write_lats, 0.50),
            percentile(&write_lats, 0.95),
            percentile(&write_lats, 0.99),
            percentile(&read_lats, 0.50),
            percentile(&read_lats, 0.95),
            percentile(&read_lats, 0.99),
            server_stats.live_entries,
            server_stats.wal_bytes,
            server_stats.total_requests,
            server_stats.rejected_connections,
        );

        if let Some(path) = report_path {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            fs::write(&path, &json)?;
        }
        print!("{json}");
        Ok(())
    })();

    let _ = fs::remove_dir_all(&dir);
    result
}

fn run_serve(wal: PathBuf, rest: &[String]) -> io::Result<()> {
    let mut bind_addr: SocketAddr = "127.0.0.1:7878".parse().expect("default loopback");
    let mut config = ServerConfig::default();
    let mut i = 0;
    while i < rest.len() {
        match rest[i].as_str() {
            "--bind" if i + 1 < rest.len() => {
                bind_addr = rest[i + 1].parse::<SocketAddr>().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid --bind address")
                })?;
                i += 2;
            }
            "--max-conns" if i + 1 < rest.len() => {
                config.max_connections = rest[i + 1].parse::<usize>().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid --max-conns value")
                })?;
                i += 2;
            }
            "--max-frame-bytes" if i + 1 < rest.len() => {
                config.max_frame_bytes = rest[i + 1].parse::<usize>().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid --max-frame-bytes value",
                    )
                })?;
                i += 2;
            }
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown serve flag: {other}"),
                ));
            }
        }
    }

    let store = Store::open(&wal)?;
    let handle = KvServer::start(bind_addr, store, config.clone())?;
    println!(
        "distributed-kv-store listening on {} (max_connections={}, max_frame_bytes={})",
        handle.local_addr(),
        config.max_connections,
        config.max_frame_bytes
    );
    loop {
        thread::sleep(Duration::from_secs(3600));
    }
}

fn run() -> io::Result<i32> {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd] if cmd == "demo" => {
            run_demo()?;
            Ok(0)
        }
        [cmd, rest @ ..] if cmd == "bench" => {
            let mut ops: usize = 500;
            let mut report: Option<PathBuf> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--ops" if i + 1 < rest.len() => {
                        ops = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --ops value")
                        })?;
                        i += 2;
                    }
                    "--report" if i + 1 < rest.len() => {
                        report = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    _ => {
                        eprintln!("Unknown bench flag: {}", rest[i]);
                        return Ok(2);
                    }
                }
            }
            run_bench(ops.max(1), report)?;
            Ok(0)
        }
        [cmd, rest @ ..] if cmd == "net-bench" => {
            let mut write_ops: usize = 400;
            let mut read_ops: usize = 4000;
            let mut clients: usize = 4;
            let mut report: Option<PathBuf> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--writes" if i + 1 < rest.len() => {
                        write_ops = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --writes value")
                        })?;
                        i += 2;
                    }
                    "--reads" if i + 1 < rest.len() => {
                        read_ops = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --reads value")
                        })?;
                        i += 2;
                    }
                    "--clients" if i + 1 < rest.len() => {
                        clients = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --clients value")
                        })?;
                        i += 2;
                    }
                    "--report" if i + 1 < rest.len() => {
                        report = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    _ => {
                        eprintln!("Unknown net-bench flag: {}", rest[i]);
                        return Ok(2);
                    }
                }
            }
            run_net_bench(write_ops.max(1), read_ops.max(1), clients.max(1), report)?;
            Ok(0)
        }
        [cmd, rest @ ..] if cmd == "fault-audit" => {
            let mut seed: u64 = 20261209;
            let mut ops: usize = 400;
            let mut report: Option<PathBuf> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--seed" if i + 1 < rest.len() => {
                        seed = rest[i + 1].parse::<u64>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --seed value")
                        })?;
                        i += 2;
                    }
                    "--ops" if i + 1 < rest.len() => {
                        ops = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --ops value")
                        })?;
                        i += 2;
                    }
                    "--report" if i + 1 < rest.len() => {
                        report = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    _ => {
                        eprintln!("Unknown fault-audit flag: {}", rest[i]);
                        return Ok(2);
                    }
                }
            }
            let audit = run_fault_injection_suite(seed, ops.max(10))?;
            let json = audit.to_json();
            if let Some(path) = report {
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        fs::create_dir_all(parent)?;
                    }
                }
                fs::write(&path, &json)?;
            }
            print!("{json}");
            Ok(0)
        }
        [cmd, rest @ ..] if cmd == "raft-sim" => {
            let mut seed = 20261227u64;
            let mut report: Option<PathBuf> = None;
            let mut i = 0usize;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--seed" if i + 1 < rest.len() => {
                        seed = rest[i + 1].parse::<u64>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --seed value")
                        })?;
                        i += 2;
                    }
                    "--report" if i + 1 < rest.len() => {
                        report = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    _ => {
                        eprintln!("Unknown raft-sim flag: {}", rest[i]);
                        return Ok(2);
                    }
                }
            }
            let audit = run_raft_consensus_audit(seed)?;
            let json = audit.to_json();
            if let Some(path) = report {
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        fs::create_dir_all(parent)?;
                    }
                }
                fs::write(&path, &json)?;
            }
            print!("{json}");
            if audit.all_passed {
                Ok(0)
            } else {
                Ok(1)
            }
        }
        [cmd, rest @ ..] if cmd == "cluster-bench" => {
            let mut ops: usize = 120;
            let mut clients: usize = 4;
            let mut seed: u64 = 20261229;
            let mut report: Option<PathBuf> = None;
            let mut i = 0usize;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--ops" if i + 1 < rest.len() => {
                        ops = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --ops value")
                        })?;
                        i += 2;
                    }
                    "--clients" if i + 1 < rest.len() => {
                        clients = rest[i + 1].parse::<usize>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --clients value")
                        })?;
                        i += 2;
                    }
                    "--seed" if i + 1 < rest.len() => {
                        seed = rest[i + 1].parse::<u64>().map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidInput, "invalid --seed value")
                        })?;
                        i += 2;
                    }
                    "--report" if i + 1 < rest.len() => {
                        report = Some(PathBuf::from(&rest[i + 1]));
                        i += 2;
                    }
                    _ => {
                        eprintln!("Unknown cluster-bench flag: {}", rest[i]);
                        return Ok(2);
                    }
                }
            }
            let audit = run_cluster_ycsb_benchmark(ops.max(12), clients.max(1), seed)?;
            let json = audit.to_json();
            if let Some(path) = report {
                if let Some(parent) = path.parent() {
                    if !parent.as_os_str().is_empty() {
                        fs::create_dir_all(parent)?;
                    }
                }
                fs::write(&path, &json)?;
            }
            print!("{json}");
            if audit.all_passed {
                Ok(0)
            } else {
                Ok(1)
            }
        }
        [cmd, wal, rest @ ..] if cmd == "serve" => {
            run_serve(PathBuf::from(wal), rest)?;
            Ok(0)
        }
        [cmd, wal, key, value] if cmd == "put" => {
            let mut store = Store::open(PathBuf::from(wal))?;
            store.put(key.as_bytes(), value.as_bytes())?;
            println!("OK");
            Ok(0)
        }
        [cmd, wal, key] if cmd == "get" => {
            let store = Store::open(PathBuf::from(wal))?;
            match store.get(key.as_bytes()) {
                Some(bytes) => {
                    io::stdout().write_all(bytes)?;
                    io::stdout().write_all(b"\n")?;
                    Ok(0)
                }
                None => Ok(1),
            }
        }
        [cmd, wal, key] if cmd == "delete" => {
            let mut store = Store::open(PathBuf::from(wal))?;
            let removed = store.delete(key.as_bytes())?;
            println!("{}", if removed { "DELETED" } else { "NOT_FOUND" });
            Ok(0)
        }
        [cmd, wal] if cmd == "compact" => {
            let mut store = Store::open(PathBuf::from(wal))?;
            let stats = store.compact()?;
            println!(
                "COMPACTED live_entries={} bytes_before={} bytes_after={}",
                stats.live_entries, stats.bytes_before, stats.bytes_after
            );
            Ok(0)
        }
        _ => {
            eprintln!(
                "Usage:\n  distributed-kv-store demo\n  distributed-kv-store bench [--ops N] [--report PATH]\n  distributed-kv-store net-bench [--writes N] [--reads N] [--clients C] [--report PATH]\n  distributed-kv-store fault-audit [--seed N] [--ops N] [--report PATH]\n  distributed-kv-store raft-sim [--seed N] [--report PATH]\n  distributed-kv-store cluster-bench [--ops N] [--clients C] [--seed N] [--report PATH]\n  distributed-kv-store serve <wal> [--bind 127.0.0.1:7878] [--max-conns N] [--max-frame-bytes N]\n  distributed-kv-store put <wal> <key> <value>\n  distributed-kv-store get <wal> <key>\n  distributed-kv-store delete <wal> <key>\n  distributed-kv-store compact <wal>"
            );
            Ok(2)
        }
    }
}

fn main() {
    match run() {
        Ok(code) => process::exit(code),
        Err(err) => {
            eprintln!("error: {err}");
            process::exit(1);
        }
    }
}

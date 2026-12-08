use distributed_kv_store::Store;
use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    process,
    time::Instant,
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
            let reopened = Store::open(&wal_path)?;
            let cs131 = String::from_utf8_lossy(reopened.get(b"course:cs131").unwrap_or_default());
            println!(
                "step 4 (post-compaction cold replay): entries={} cs131={}",
                reopened.len(),
                cs131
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
                "Usage:\n  distributed-kv-store demo\n  distributed-kv-store bench [--ops N] [--report PATH]\n  distributed-kv-store put <wal> <key> <value>\n  distributed-kv-store get <wal> <key>\n  distributed-kv-store delete <wal> <key>\n  distributed-kv-store compact <wal>"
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

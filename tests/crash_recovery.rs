use distributed_kv_store::{Store, WAL_V2_MAGIC};
use std::{
    env,
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = env::temp_dir().join(format!(
            "kv-proc-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn wal(&self) -> PathBuf {
        self.0.join("store.wal")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_distributed-kv-store")
}

#[test]
fn child_process_crash_tail_truncation_and_recovery_binary_v2() {
    let temp = TempDir::new();
    let wal = temp.wal();
    let wal_str = wal.to_str().unwrap();

    // 1. Child processes write committed CRC32 binary v2 records and exit cleanly.
    let status = Command::new(bin())
        .args(["put", wal_str, "alpha", "one"])
        .status()
        .unwrap();
    assert!(status.success());

    let status = Command::new(bin())
        .args(["put", wal_str, "beta", "two"])
        .status()
        .unwrap();
    assert!(status.success());

    assert!(fs::read(&wal).unwrap().starts_with(WAL_V2_MAGIC));

    // 2. Simulate an ungraceful process death mid-append (truncated binary frame).
    {
        let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
        file.write_all(&[1u8, 5, 0, 0, 0, 5, 0, 0, 0, b'g', b'a', b'm'])
            .unwrap();
        file.sync_data().unwrap();
    }

    // 3. New process opens the WAL, truncates the torn tail, and appends a new key.
    let status = Command::new(bin())
        .args(["put", wal_str, "delta", "four"])
        .status()
        .unwrap();
    assert!(status.success());

    // 4. Verify committed keys exist and torn key was discarded.
    let out_alpha = Command::new(bin())
        .args(["get", wal_str, "alpha"])
        .output()
        .unwrap();
    assert!(out_alpha.status.success());
    assert_eq!(out_alpha.stdout, b"one\n");

    let out_delta = Command::new(bin())
        .args(["get", wal_str, "delta"])
        .output()
        .unwrap();
    assert!(out_delta.status.success());
    assert_eq!(out_delta.stdout, b"four\n");

    let out_gamma = Command::new(bin())
        .args(["get", wal_str, "gamma"])
        .output()
        .unwrap();
    assert_eq!(out_gamma.status.code(), Some(1));
}

#[test]
fn child_process_fails_closed_on_binary_v2_crc32_corruption() {
    let temp = TempDir::new();
    let wal = temp.wal();
    let wal_str = wal.to_str().unwrap();

    assert!(Command::new(bin())
        .args(["put", wal_str, "alpha", "secret-payload"])
        .status()
        .unwrap()
        .success());

    let mut raw = fs::read(&wal).unwrap();
    let idx = raw.len() - 6;
    raw[idx] ^= 0x80;
    fs::write(&wal, &raw).unwrap();

    let out = Command::new(bin())
        .args(["get", wal_str, "alpha"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    // Fail-closed invariant: corrupted complete binary records are never silently truncated.
    assert_eq!(fs::read(&wal).unwrap(), raw);
}

#[test]
fn child_process_fails_closed_on_legacy_malformed_complete_record() {
    let temp = TempDir::new();
    let wal = temp.wal();
    let wal_str = wal.to_str().unwrap();

    fs::write(&wal, b"P\t61\t62\nP\tnot_hex\t62\n").unwrap();
    let original_bytes = fs::read(&wal).unwrap();

    let out = Command::new(bin())
        .args(["get", wal_str, "a"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert_eq!(fs::read(&wal).unwrap(), original_bytes);
}

#[test]
fn child_process_rejected_while_parent_holds_exclusive_lock() {
    let temp = TempDir::new();
    let wal = temp.wal();
    let wal_str = wal.to_str().unwrap();

    let mut parent = Store::open(&wal).unwrap();
    parent.put(b"owner", b"parent").unwrap();

    // Child process must fail immediately while parent holds the exclusive lockfile.
    let blocked = Command::new(bin())
        .args(["put", wal_str, "intruder", "blocked"])
        .output()
        .unwrap();
    assert!(!blocked.status.success());
    let stderr = String::from_utf8_lossy(&blocked.stderr);
    assert!(
        stderr.contains("lock"),
        "expected lock contention error, got: {stderr}"
    );

    drop(parent);

    // Once parent drops the Store, child process acquires lock and compacts cleanly.
    assert!(Command::new(bin())
        .args(["put", wal_str, "next", "allowed"])
        .status()
        .unwrap()
        .success());
    assert!(Command::new(bin())
        .args(["compact", wal_str])
        .status()
        .unwrap()
        .success());

    let out = Command::new(bin())
        .args(["get", wal_str, "next"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(out.stdout, b"allowed\n");
}

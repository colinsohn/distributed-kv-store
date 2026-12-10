use distributed_kv_store::{
    fault_injection::run_fault_injection_suite, Store, WalFormat, WAL_V2_MAGIC,
};
use std::{
    env, fs, io,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let dir = env::temp_dir().join(format!(
            "kv-fi-test-{}-{}",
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

#[test]
fn corrupted_v2_magic_header_fails_closed_even_without_newlines() {
    let temp = TempDir::new();
    let wal = temp.wal();
    {
        let mut s = Store::open(&wal).unwrap();
        // Choose key/value bytes with no 0x0a ('\n') byte to test the exact historical bug
        // where corrupted magic fell through to legacy v1 and truncated the entire file.
        s.put(b"alpha", b"beta").unwrap();
    }
    let mut raw = fs::read(&wal).unwrap();
    assert!(raw.starts_with(WAL_V2_MAGIC));
    assert!(!raw.contains(&b'\n'));

    for byte_idx in 0..WAL_V2_MAGIC.len() {
        let mut mutated = raw.clone();
        mutated[byte_idx] ^= 0x01;
        fs::write(&wal, &mutated).unwrap();
        let err = Store::open(&wal)
            .err()
            .expect("corrupted magic header must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            fs::read(&wal).unwrap(),
            mutated,
            "corrupted WAL must never be silently truncated"
        );
    }
    // Restoring original bytes reopens cleanly.
    fs::write(&wal, &raw).unwrap();
    let clean = Store::open(&wal).unwrap();
    assert_eq!(clean.get(b"alpha"), Some(&b"beta"[..]));
    raw.clear();
}

#[test]
fn streaming_replay_bounds_frame_buffer_and_tracks_stats() {
    let temp = TempDir::new();
    let wal = temp.wal();
    {
        let mut s = Store::open(&wal).unwrap();
        let payload = vec![b'z'; 1024];
        for i in 0..120u32 {
            let key = format!("k:{:02}", i % 16);
            s.put(key.as_bytes(), &payload).unwrap();
        }
    }
    let reopened = Store::open(&wal).unwrap();
    let stats = reopened.replay_stats();
    assert_eq!(stats.format, WalFormat::BinaryV2);
    assert_eq!(stats.records_replayed, 120);
    assert_eq!(stats.truncated_tail_bytes, 0);
    assert!(stats.bytes_replayed > 120_000);
    // Single-frame scratch buffer stays bounded at O(single record), < 2 KiB for 120+ KiB WAL.
    assert!(stats.peak_frame_buffer_bytes < 2048);
    assert_eq!(reopened.len(), 16);
}

#[test]
fn deterministic_fault_injection_suite_passes_all_invariants() {
    let report = run_fault_injection_suite(20261209, 250).unwrap();
    assert!(report.bit_flip_offsets_tested > 100);
    assert_eq!(report.bit_flip_silent_corruptions, 0);
    assert!(report.bit_flip_file_preserved_on_error);
    assert_eq!(
        report.truncation_lengths_tested,
        report.truncation_prefix_linearizable_passes
    );
    assert!(report.orphan_compact_tmp_recovered);
    assert!(report.streaming_replay_oracle_verified);
    assert!(report.streaming_replay_wal_bytes > 500_000);
    assert!(report.streaming_replay_peak_frame_buffer_bytes < 4096);
}

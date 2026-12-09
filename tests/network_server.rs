use distributed_kv_store::{
    protocol::{
        read_response, Response, FRAME_HEADER_BYTES, PROTOCOL_MAGIC, PROTOCOL_VERSION, REQ_PUT,
        STATUS_ERR_BAD_REQUEST, STATUS_ERR_TOO_LARGE,
    },
    server::{ClientError, KvClient, KvServer, ServerConfig},
    Store,
};
use std::{
    fs,
    io::Write,
    net::TcpStream,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Barrier,
    },
    thread,
    time::Duration,
};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "kv-net-test-{prefix}-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn wal(&self) -> PathBuf {
        self.0.join("server.wal")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn tcp_crud_compact_stats_and_cold_recovery() {
    let dir = TempDir::new("crud");
    let wal = dir.wal();
    let store = Store::open(&wal).unwrap();
    let handle = KvServer::start(
        "127.0.0.1:0".parse().unwrap(),
        store,
        ServerConfig::default(),
    )
    .unwrap();
    let addr = handle.local_addr();

    {
        let mut client = KvClient::connect(addr).unwrap();
        client.ping().unwrap();
        assert_eq!(client.get(b"missing").unwrap(), None);

        client.put(b"k1", b"v1").unwrap();
        client.put(b"k1", b"v2").unwrap();
        client.put(&[0, 255, 10], &[1, 2, 3, 0]).unwrap();
        client.put(b"gone", b"temp").unwrap();

        assert_eq!(client.get(b"k1").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(client.get(&[0, 255, 10]).unwrap(), Some(vec![1, 2, 3, 0]));
        assert!(client.delete(b"gone").unwrap());
        assert!(!client.delete(b"gone").unwrap());
        assert_eq!(client.get(b"gone").unwrap(), None);

        // Invalid empty key returns BadRequest without terminating the connection.
        assert!(matches!(
            client.put(b"", b"bad"),
            Err(ClientError::BadRequest(_))
        ));
        assert_eq!(client.get(b"k1").unwrap(), Some(b"v2".to_vec()));

        let compact = client.compact().unwrap();
        assert_eq!(compact.live_entries, 2);
        assert!(compact.bytes_after < compact.bytes_before);

        let stats = client.stats().unwrap();
        assert_eq!(stats.live_entries, 2);
        assert_eq!(stats.rejected_connections, 0);
        assert!(stats.total_requests >= 11);
    }

    handle.shutdown();

    // Cold reopen confirms WAL durability and clean lock release after shutdown.
    let reopened = Store::open(&wal).unwrap();
    assert_eq!(reopened.len(), 2);
    assert_eq!(reopened.get(b"k1"), Some(&b"v2"[..]));
    assert_eq!(reopened.get(&[0, 255, 10]), Some(&[1, 2, 3, 0][..]));
}

#[test]
fn concurrent_clients_preserve_all_durable_writes() {
    let dir = TempDir::new("concurrent");
    let wal = dir.wal();
    let store = Store::open(&wal).unwrap();
    let handle = KvServer::start(
        "127.0.0.1:0".parse().unwrap(),
        store,
        ServerConfig::default(),
    )
    .unwrap();
    let addr = handle.local_addr();

    let num_clients = 6usize;
    let ops_per_client = 25usize;
    let barrier = Arc::new(Barrier::new(num_clients));
    let mut threads = Vec::new();
    for cid in 0..num_clients {
        let b = Arc::clone(&barrier);
        threads.push(thread::spawn(move || {
            let mut client = KvClient::connect(addr).unwrap();
            b.wait();
            for i in 0..ops_per_client {
                let k = format!("worker-{cid}:key-{i}");
                let v = format!("val-{cid}-{i}");
                client.put(k.as_bytes(), v.as_bytes()).unwrap();
                let got = client.get(k.as_bytes()).unwrap();
                assert_eq!(got.as_deref(), Some(v.as_bytes()));
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }

    let stats = handle.stats().unwrap();
    assert_eq!(stats.live_entries, (num_clients * ops_per_client) as u64);
    handle.shutdown();

    let reopened = Store::open(&wal).unwrap();
    assert_eq!(reopened.len(), num_clients * ops_per_client);
}

#[test]
fn bounded_concurrency_rejects_excess_connections_and_recovers() {
    let dir = TempDir::new("overloaded");
    let wal = dir.wal();
    let store = Store::open(&wal).unwrap();
    let config = ServerConfig {
        max_connections: 2,
        read_timeout: Some(Duration::from_secs(5)),
        write_timeout: Some(Duration::from_secs(5)),
        ..ServerConfig::default()
    };
    let handle = KvServer::start("127.0.0.1:0".parse().unwrap(), store, config).unwrap();
    let addr = handle.local_addr();

    let mut c1 = KvClient::connect(addr).unwrap();
    let mut c2 = KvClient::connect(addr).unwrap();
    // Ensure both connections are registered and active on the server.
    c1.ping().unwrap();
    c2.ping().unwrap();

    let mut c3 = KvClient::connect(addr).unwrap();
    let err = c3.ping().expect_err("3rd connection must be rejected");
    assert!(
        matches!(err, ClientError::Overloaded(_)),
        "expected Overloaded, got {err:?}"
    );
    drop(c3);

    let stats = c1.stats().unwrap();
    assert_eq!(stats.active_connections, 2);
    assert!(stats.rejected_connections >= 1);

    // Releasing one client frees a slot cleanly.
    drop(c2);
    let mut recovered = false;
    for _ in 0..20 {
        if let Ok(mut c4) = KvClient::connect(addr) {
            if c4.ping().is_ok() {
                recovered = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(15));
    }
    assert!(
        recovered,
        "server must accept new client after permit release"
    );
    drop(c1);
    handle.shutdown();
}

#[test]
fn rejects_oversized_frame_and_bad_magic_without_crashing_server() {
    let dir = TempDir::new("bounds");
    let wal = dir.wal();
    let store = Store::open(&wal).unwrap();
    let config = ServerConfig {
        max_connections: 4,
        max_frame_bytes: 64,
        ..ServerConfig::default()
    };
    let handle = KvServer::start("127.0.0.1:0".parse().unwrap(), store, config).unwrap();
    let addr = handle.local_addr();

    // 1. Oversized frame header (claims 50,000 bytes, exceeding 64-byte cap).
    {
        let mut raw = TcpStream::connect(addr).unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut header = [0u8; FRAME_HEADER_BYTES];
        header[0..4].copy_from_slice(PROTOCOL_MAGIC);
        header[4] = PROTOCOL_VERSION;
        header[5] = REQ_PUT;
        header[8..12].copy_from_slice(&(50_000u32).to_le_bytes());
        raw.write_all(&header).unwrap();
        raw.flush().unwrap();

        let resp = read_response(&mut raw, 1024).unwrap();
        assert!(
            matches!(
                resp,
                Response::Error {
                    status: STATUS_ERR_TOO_LARGE,
                    ..
                }
            ),
            "expected STATUS_ERR_TOO_LARGE, got {resp:?}"
        );
    }

    // 2. Malformed magic header.
    {
        let mut raw = TcpStream::connect(addr).unwrap();
        raw.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        raw.write_all(b"GET / HTTP/1").unwrap();
        raw.flush().unwrap();

        let resp = read_response(&mut raw, 1024).unwrap();
        assert!(
            matches!(
                resp,
                Response::Error {
                    status: STATUS_ERR_BAD_REQUEST,
                    ..
                }
            ),
            "expected STATUS_ERR_BAD_REQUEST, got {resp:?}"
        );
    }

    // 3. Server remains healthy for valid clients.
    let mut healthy = KvClient::connect(addr).unwrap();
    healthy.put(b"ok", b"yes").unwrap();
    assert_eq!(healthy.get(b"ok").unwrap(), Some(b"yes".to_vec()));
    drop(healthy);
    handle.shutdown();
}

#[test]
fn slowloris_client_evicted_by_read_timeout_releasing_permit() {
    let dir = TempDir::new("slowloris");
    let wal = dir.wal();
    let store = Store::open(&wal).unwrap();
    let config = ServerConfig {
        max_connections: 1,
        read_timeout: Some(Duration::from_millis(120)),
        write_timeout: Some(Duration::from_millis(500)),
        ..ServerConfig::default()
    };
    let handle = KvServer::start("127.0.0.1:0".parse().unwrap(), store, config).unwrap();
    let addr = handle.local_addr();

    // Connect and send only 3 bytes of a 12-byte header, then stall.
    let mut stalled = TcpStream::connect(addr).unwrap();
    stalled.write_all(b"DKV").unwrap();
    stalled.flush().unwrap();

    // Wait for read_timeout to evict the stalled connection and release the single permit.
    let mut accepted_after_eviction = false;
    for _ in 0..30 {
        if let Ok(mut client) = KvClient::connect(addr) {
            if client.ping().is_ok() {
                accepted_after_eviction = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        accepted_after_eviction,
        "stalled slowloris client must be evicted on read_timeout"
    );
    drop(stalled);
    handle.shutdown();
}

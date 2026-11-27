use distributed_kv_store::Store;
use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    process,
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
                "step 1 (initial writes): entries={} deleted_scratch={}",
                store.len(),
                deleted
            );
        }

        // Simulate an interrupted write leaving an unterminated tail record.
        {
            let mut raw = OpenOptions::new().append(true).open(&wal_path)?;
            raw.write_all(b"P\t746f726e\t76616c")?;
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
            recovered.put(b"course:cs131", b"programming-languages")?;
        }

        {
            let reopened = Store::open(&wal_path)?;
            let cs131 = String::from_utf8_lossy(reopened.get(b"course:cs131").unwrap_or_default());
            println!(
                "step 3 (post-recovery append replay): entries={} cs131={}",
                reopened.len(),
                cs131
            );
        }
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
        _ => {
            eprintln!(
                "Usage:\n  distributed-kv-store demo\n  distributed-kv-store put <wal> <key> <value>\n  distributed-kv-store get <wal> <key>\n  distributed-kv-store delete <wal> <key>"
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

//! Single-writer, local durable key-value store. No replication yet.
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

pub struct Store {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
    wal: File,
    poisoned: bool,
}
const MAX_FIELD: usize = 1024 * 1024;
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .concat()
}
fn unhex(s: &str) -> io::Result<Vec<u8>> {
    if s.len() % 2 != 0 || s.len() / 2 > MAX_FIELD || !s.is_ascii() {
        return Err(invalid("invalid WAL field"));
    }
    s.as_bytes()
        .chunks_exact(2)
        .map(|b| {
            let p = std::str::from_utf8(b).map_err(|_| invalid("invalid WAL encoding"))?;
            u8::from_str_radix(p, 16).map_err(|_| invalid("invalid WAL hex"))
        })
        .collect()
}
impl Store {
    /// One process must own the WAL exclusively. No multi-process locking yet.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let mut bytes = Vec::new();
        wal.read_to_end(&mut bytes)?;
        let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        let mut entries = BTreeMap::new();
        let records =
            std::str::from_utf8(&bytes[..complete]).map_err(|_| invalid("non-UTF8 WAL"))?;
        for line in records.lines() {
            let parts: Vec<_> = line.split('\t').collect();
            match parts.as_slice() {
                ["P", key, value] => {
                    let k = unhex(key)?;
                    if k.is_empty() {
                        return Err(invalid("empty WAL key"));
                    }
                    entries.insert(k, unhex(value)?);
                }
                ["D", key] => {
                    let k = unhex(key)?;
                    if k.is_empty() {
                        return Err(invalid("empty WAL key"));
                    }
                    entries.remove(&k);
                }
                _ => return Err(invalid("invalid WAL record")),
            }
        }
        // Only an incomplete final line can be discarded; malformed complete records fail closed.
        if complete != bytes.len() {
            wal.set_len(complete as u64)?;
            wal.sync_data()?;
        }
        wal.seek(SeekFrom::End(0))?;
        Ok(Self {
            entries,
            wal,
            poisoned: false,
        })
    }
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.entries.get(key).map(Vec::as_slice)
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn append(&mut self, record: &str) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "WAL write failed; reopen store before retrying",
            ));
        }
        if let Err(error) = self
            .wal
            .write_all(record.as_bytes())
            .and_then(|_| self.wal.sync_data())
        {
            self.poisoned = true;
            return Err(error);
        }
        Ok(())
    }
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        if key.is_empty() || key.len() > MAX_FIELD || value.len() > MAX_FIELD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid key/value length",
            ));
        }
        self.append(&format!("P\t{}\t{}\n", hex(key), hex(value)))?;
        self.entries.insert(key.to_vec(), value.to_vec());
        Ok(())
    }
    pub fn delete(&mut self, key: &[u8]) -> io::Result<bool> {
        if key.is_empty() || key.len() > MAX_FIELD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid key length",
            ));
        }
        if !self.entries.contains_key(key) {
            return Ok(false);
        }
        self.append(&format!("D\t{}\n", hex(key)))?;
        Ok(self.entries.remove(key).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "kv-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
        fn wal(&self) -> PathBuf {
            self.0.join("test.wal")
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn replay_overwrites_and_deletes() {
        let temp = Temp::new();
        let path = temp.wal();
        {
            let mut s = Store::open(&path).unwrap();
            assert!(s.is_empty());
            s.put(b"key", b"old").unwrap();
            s.put(b"key", b"new").unwrap();
            s.put(b"gone", b"v").unwrap();
            assert_eq!(s.len(), 2);
            assert!(s.delete(b"gone").unwrap());
            assert!(!s.delete(b"missing").unwrap());
            assert_eq!(s.len(), 1);
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(s.get(b"key"), Some(&b"new"[..]));
        assert_eq!(s.get(b"gone"), None);
    }
    #[test]
    fn binary_and_empty_values_round_trip() {
        let temp = Temp::new();
        let path = temp.wal();
        {
            let mut s = Store::open(&path).unwrap();
            s.put(&[0, 255, 10], b"").unwrap();
            s.put(b"binary", &[0, 10, 255]).unwrap();
        }
        let s = Store::open(&path).unwrap();
        assert_eq!(s.get(&[0, 255, 10]), Some(&b""[..]));
        assert_eq!(s.get(b"binary"), Some(&[0, 10, 255][..]));
    }
    #[test]
    fn incomplete_tail_repaired_before_append() {
        let temp = Temp::new();
        let path = temp.wal();
        fs::write(&path, b"P\t61\t62\nP\t63\t").unwrap();
        {
            let mut s = Store::open(&path).unwrap();
            assert_eq!(s.get(b"a"), Some(&b"b"[..]));
            s.put(b"c", b"d").unwrap();
        }
        assert_eq!(Store::open(&path).unwrap().get(b"c"), Some(&b"d"[..]));
    }
    #[test]
    fn malformed_complete_record_rejected() {
        let temp = Temp::new();
        let path = temp.wal();
        fs::write(&path, b"P\tzz\t62\n").unwrap();
        assert!(Store::open(&path).is_err());
    }
    #[test]
    fn invalid_key_rejected() {
        let temp = Temp::new();
        let mut s = Store::open(temp.wal()).unwrap();
        assert!(s.put(b"", b"value").is_err());
        assert!(s.delete(b"").is_err());
        let oversized = vec![b'x'; MAX_FIELD + 1];
        assert!(s.put(&oversized, b"v").is_err());
        assert!(s.put(b"k", &oversized).is_err());
    }
}

//! Single-node durable key-value storage engine with exclusive OS file locking,
//! CRC32-checksummed binary WAL framing, directory fsyncs, atomic snapshot compaction,
//! and a bounded-concurrency framed binary TCP server (`DKVP` v1).
//! No multi-node replication or Raft consensus yet.

pub mod protocol;
pub mod server;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

/// Maximum key or value payload size (1 MiB).
pub const MAX_FIELD: usize = 1024 * 1024;

/// 8-byte file header identifying binary CRC32 WAL v2 files.
pub const WAL_V2_MAGIC: &[u8; 8] = b"DKV2\x00\x00\x00\x01";

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;
const FRAME_HEADER_LEN: usize = 1 + 4 + 4; // op + key_len + val_len
const FRAME_CRC_LEN: usize = 4;

/// Active on-disk WAL encoding for a `Store`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFormat {
    /// Legacy v1 newline-delimited hex text records (`P\t<hex>\t<hex>\n`).
    LegacyHexV1,
    /// Binary length-prefixed frames with per-record IEEE CRC32 checksums.
    BinaryV2,
}

/// Summary returned by `Store::compact`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionStats {
    pub live_entries: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Computes the standard IEEE 802.3 CRC32 checksum over `bytes`.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[idx];
    }
    !crc
}

type EntryMap = BTreeMap<Vec<u8>, Vec<u8>>;

pub struct Store {
    path: PathBuf,
    entries: EntryMap,
    wal: File,
    format: WalFormat,
    // Held for the lifetime of `Store` on a dedicated `<wal>.lock` file so
    // atomic `rename`-based compaction never drops or splits the OS file lock.
    _lock_file: File,
    poisoned: bool,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn lock_path_for(wal_path: &Path) -> PathBuf {
    let mut os = wal_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

fn compact_tmp_path_for(wal_path: &Path) -> PathBuf {
    let mut os = wal_path.as_os_str().to_os_string();
    os.push(".compact.tmp");
    PathBuf::from(os)
}

fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let dir = File::open(parent)?;
        dir.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .concat()
}

fn unhex(s: &str) -> io::Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) || s.len() / 2 > MAX_FIELD || !s.is_ascii() {
        return Err(invalid("invalid WAL field"));
    }
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| {
            let p = std::str::from_utf8(b).map_err(|_| invalid("invalid WAL encoding"))?;
            u8::from_str_radix(p, 16).map_err(|_| invalid("invalid WAL hex"))
        })
        .collect()
}

fn encode_v2_frame(op: u8, key: &[u8], value: &[u8]) -> Vec<u8> {
    let total = FRAME_HEADER_LEN + key.len() + value.len() + FRAME_CRC_LEN;
    let mut buf = Vec::with_capacity(total);
    buf.push(op);
    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
    buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
}

fn replay_binary_v2(bytes: &[u8]) -> io::Result<(EntryMap, usize)> {
    if !bytes.starts_with(WAL_V2_MAGIC) {
        return Err(invalid("missing binary WAL v2 magic header"));
    }
    let mut entries = BTreeMap::new();
    let mut offset = WAL_V2_MAGIC.len();

    while offset < bytes.len() {
        let remaining = bytes.len() - offset;
        if remaining < FRAME_HEADER_LEN {
            // Incomplete header at the tail of the WAL: truncate cleanly to `offset`.
            break;
        }
        let op = bytes[offset];
        let key_len = u32::from_le_bytes(
            bytes[offset + 1..offset + 5]
                .try_into()
                .expect("4-byte key_len slice"),
        ) as usize;
        let val_len = u32::from_le_bytes(
            bytes[offset + 5..offset + 9]
                .try_into()
                .expect("4-byte val_len slice"),
        ) as usize;

        if op != OP_PUT && op != OP_DELETE {
            return Err(invalid("invalid binary WAL opcode"));
        }
        if key_len == 0 || key_len > MAX_FIELD || val_len > MAX_FIELD {
            return Err(invalid("invalid binary WAL field length"));
        }
        if op == OP_DELETE && val_len != 0 {
            return Err(invalid("delete WAL record must have zero-length value"));
        }

        let frame_len = FRAME_HEADER_LEN
            .checked_add(key_len)
            .and_then(|n| n.checked_add(val_len))
            .and_then(|n| n.checked_add(FRAME_CRC_LEN))
            .ok_or_else(|| invalid("binary WAL frame length overflow"))?;

        if remaining < frame_len {
            // Torn final frame payload or CRC: truncate cleanly to `offset`.
            break;
        }

        let payload_end = offset + FRAME_HEADER_LEN + key_len + val_len;
        let expected_crc = u32::from_le_bytes(
            bytes[payload_end..payload_end + FRAME_CRC_LEN]
                .try_into()
                .expect("4-byte crc32 slice"),
        );
        let actual_crc = crc32(&bytes[offset..payload_end]);
        if actual_crc != expected_crc {
            return Err(invalid("binary WAL record CRC32 checksum mismatch"));
        }

        let key_start = offset + FRAME_HEADER_LEN;
        let val_start = key_start + key_len;
        let key = bytes[key_start..val_start].to_vec();
        match op {
            OP_PUT => {
                let value = bytes[val_start..payload_end].to_vec();
                entries.insert(key, value);
            }
            OP_DELETE => {
                entries.remove(&key);
            }
            _ => unreachable!(),
        }
        offset += frame_len;
    }

    Ok((entries, offset))
}

fn replay_legacy_hex_v1(bytes: &[u8]) -> io::Result<(EntryMap, usize)> {
    let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    let mut entries = BTreeMap::new();
    let records = std::str::from_utf8(&bytes[..complete]).map_err(|_| invalid("non-UTF8 WAL"))?;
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
    Ok((entries, complete))
}

impl Store {
    /// Opens or creates a durable local KV store at `path`, acquiring an exclusive
    /// non-blocking OS advisory lock on `<path>.lock`.
    ///
    /// Fails with `ErrorKind::WouldBlock` if another handle or process already owns
    /// the store. Fails closed (`ErrorKind::InvalidData`) without modifying the WAL
    /// if any complete record is malformed or fails CRC32 verification.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let lock_path = lock_path_for(&path);
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        lock_file.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "store lock is already held by another writer",
            ),
            TryLockError::Error(io_err) => io_err,
        })?;

        let existed = path.exists();
        let mut wal = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let mut bytes = Vec::new();
        wal.read_to_end(&mut bytes)?;

        let (entries, format) = if bytes.is_empty() {
            wal.write_all(WAL_V2_MAGIC)?;
            wal.sync_all()?;
            if !existed {
                sync_parent_dir(&path)?;
            }
            (BTreeMap::new(), WalFormat::BinaryV2)
        } else if bytes.starts_with(WAL_V2_MAGIC) {
            let (entries, valid_end) = replay_binary_v2(&bytes)?;
            if valid_end != bytes.len() {
                wal.set_len(valid_end as u64)?;
                wal.sync_data()?;
            }
            (entries, WalFormat::BinaryV2)
        } else {
            let (entries, complete) = replay_legacy_hex_v1(&bytes)?;
            if complete != bytes.len() {
                wal.set_len(complete as u64)?;
                wal.sync_data()?;
            }
            (entries, WalFormat::LegacyHexV1)
        };

        wal.seek(SeekFrom::End(0))?;
        Ok(Self {
            path,
            entries,
            wal,
            format,
            _lock_file: lock_file,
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

    pub fn format(&self) -> WalFormat {
        self.format
    }

    pub fn wal_len(&self) -> io::Result<u64> {
        Ok(self.wal.metadata()?.len())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.entries
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
    }

    fn append_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.poisoned {
            return Err(io::Error::other(
                "WAL write failed; reopen store before retrying",
            ));
        }
        if let Err(error) = self.wal.write_all(bytes).and_then(|_| self.wal.sync_data()) {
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
        match self.format {
            WalFormat::BinaryV2 => {
                let frame = encode_v2_frame(OP_PUT, key, value);
                self.append_bytes(&frame)?;
            }
            WalFormat::LegacyHexV1 => {
                let line = format!("P\t{}\t{}\n", hex(key), hex(value));
                self.append_bytes(line.as_bytes())?;
            }
        }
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
        match self.format {
            WalFormat::BinaryV2 => {
                let frame = encode_v2_frame(OP_DELETE, key, &[]);
                self.append_bytes(&frame)?;
            }
            WalFormat::LegacyHexV1 => {
                let line = format!("D\t{}\n", hex(key));
                self.append_bytes(line.as_bytes())?;
            }
        }
        Ok(self.entries.remove(key).is_some())
    }

    /// Atomically compacts the active WAL into a minimal CRC32-checksummed binary v2
    /// snapshot containing only currently live entries.
    ///
    /// Writes to `<wal>.compact.tmp`, calls `sync_all()`, atomically replaces `<wal>` via
    /// `fs::rename()`, fsyncs the parent directory, and switches the active handle to the
    /// compacted file while keeping the exclusive `<wal>.lock` held throughout.
    pub fn compact(&mut self) -> io::Result<CompactionStats> {
        if self.poisoned {
            return Err(io::Error::other(
                "WAL write failed; reopen store before compacting",
            ));
        }

        let bytes_before = self.wal.metadata()?.len();
        let tmp_path = compact_tmp_path_for(&self.path);

        let write_result = (|| -> io::Result<u64> {
            let mut tmp = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            tmp.write_all(WAL_V2_MAGIC)?;
            for (k, v) in &self.entries {
                let frame = encode_v2_frame(OP_PUT, k, v);
                tmp.write_all(&frame)?;
            }
            tmp.sync_all()?;
            Ok(tmp.metadata()?.len())
        })();

        let bytes_after = match write_result {
            Ok(len) => len,
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
        };

        fs::rename(&tmp_path, &self.path)?;
        sync_parent_dir(&self.path)?;

        let mut new_wal = OpenOptions::new().read(true).write(true).open(&self.path)?;
        new_wal.seek(SeekFrom::End(0))?;
        self.wal = new_wal;
        self.format = WalFormat::BinaryV2;

        Ok(CompactionStats {
            live_entries: self.entries.len(),
            bytes_before,
            bytes_after,
        })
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
    fn crc32_matches_ieee_standard_vector() {
        assert_eq!(crc32(b""), 0x0000_0000);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn replay_overwrites_and_deletes() {
        let temp = Temp::new();
        let path = temp.wal();
        {
            let mut s = Store::open(&path).unwrap();
            assert_eq!(s.format(), WalFormat::BinaryV2);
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
        assert_eq!(s.format(), WalFormat::BinaryV2);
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
    fn binary_v2_torn_tail_repaired_before_append() {
        let temp = Temp::new();
        let path = temp.wal();
        {
            let mut s = Store::open(&path).unwrap();
            s.put(b"a", b"b").unwrap();
        }
        // Append a torn binary v2 frame (truncated before payload/CRC completes).
        let full_frame = encode_v2_frame(OP_PUT, b"torn", b"partial-value");
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&full_frame[..full_frame.len() - 3]).unwrap();
            f.sync_data().unwrap();
        }
        {
            let mut s = Store::open(&path).unwrap();
            assert_eq!(s.get(b"a"), Some(&b"b"[..]));
            assert_eq!(s.get(b"torn"), None);
            s.put(b"c", b"d").unwrap();
        }
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.get(b"a"), Some(&b"b"[..]));
        assert_eq!(reopened.get(b"c"), Some(&b"d"[..]));
        assert_eq!(reopened.get(b"torn"), None);
    }

    #[test]
    fn binary_v2_bit_flip_fails_closed_without_truncating() {
        let temp = Temp::new();
        let path = temp.wal();
        {
            let mut s = Store::open(&path).unwrap();
            s.put(b"alpha", b"important-data").unwrap();
            s.put(b"beta", b"more-data").unwrap();
        }
        let mut raw = fs::read(&path).unwrap();
        // Flip a single bit inside the first record's value payload.
        let flip_idx = WAL_V2_MAGIC.len() + FRAME_HEADER_LEN + 6;
        raw[flip_idx] ^= 0x01;
        fs::write(&path, &raw).unwrap();

        let err = Store::open(&path).err().expect("bit-flip must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        // Fail-closed invariant: corrupted WAL is never silently modified or truncated.
        assert_eq!(fs::read(&path).unwrap(), raw);
    }

    #[test]
    fn incomplete_tail_repaired_before_append() {
        let temp = Temp::new();
        let path = temp.wal();
        fs::write(&path, b"P\t61\t62\nP\t63\t").unwrap();
        {
            let mut s = Store::open(&path).unwrap();
            assert_eq!(s.format(), WalFormat::LegacyHexV1);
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

    #[test]
    fn exclusive_lock_blocks_concurrent_writer_and_releases_on_drop() {
        let temp = Temp::new();
        let path = temp.wal();
        let first = Store::open(&path).unwrap();
        let err = Store::open(&path)
            .err()
            .expect("second open must fail while lock is held");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        drop(first);
        let second = Store::open(&path).unwrap();
        assert!(second.is_empty());
    }

    #[test]
    fn atomic_compaction_reclaims_overwrites_upgrades_v1_and_keeps_lock() {
        let temp = Temp::new();
        let path = temp.wal();
        // Start from a legacy v1 WAL with obsolete overwrites and deletes.
        fs::write(
            &path,
            b"P\t6b31\t7631\nP\t6b31\t7632\nP\t6b32\t7633\nD\t6b32\n",
        )
        .unwrap();
        {
            let mut s = Store::open(&path).unwrap();
            assert_eq!(s.format(), WalFormat::LegacyHexV1);
            for i in 0..40u32 {
                s.put(b"hot-key", format!("val-{i:04}").as_bytes()).unwrap();
            }
            let stats = s.compact().unwrap();
            assert_eq!(s.format(), WalFormat::BinaryV2);
            assert_eq!(stats.live_entries, 2);
            assert!(stats.bytes_after < stats.bytes_before);

            // Exclusive lock must still prevent a second writer after rename-based compaction.
            let err = Store::open(&path)
                .err()
                .expect("lock must persist across compaction rename");
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

            // Subsequent writes append cleanly to the compacted BinaryV2 file.
            s.put(b"after-compact", b"ok").unwrap();
        }

        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.format(), WalFormat::BinaryV2);
        assert_eq!(reopened.len(), 3);
        assert_eq!(reopened.get(b"k1"), Some(&b"v2"[..]));
        assert_eq!(reopened.get(b"k2"), None);
        assert_eq!(reopened.get(b"hot-key"), Some(&b"val-0039"[..]));
        assert_eq!(reopened.get(b"after-compact"), Some(&b"ok"[..]));
    }
}

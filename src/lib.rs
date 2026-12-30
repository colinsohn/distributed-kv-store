//! Durable key-value storage engine with exclusive OS file locking,
//! CRC32-checksummed binary WAL framing, directory fsyncs, atomic snapshot compaction,
//! bounded-concurrency framed binary TCP server (`DKVP` v1), deterministic Raft
//! consensus state machine with `InstallSnapshot` & `ReadIndex`, real multi-node TCP
//! Raft cluster transport (`DKRR` v1), and exact Wing-Gong linearizability verification.

pub mod cluster;
pub mod fault_injection;
pub mod linearizability;
pub mod protocol;
pub mod raft;
pub mod server;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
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
const STREAM_BUF_CAPACITY: usize = 64 * 1024;
// Maximum valid legacy v1 hex line: "P\t" + 2*MAX_FIELD + "\t" + 2*MAX_FIELD + "\n"
const MAX_LEGACY_LINE_BYTES: usize = 4 + (4 * MAX_FIELD);

/// Active on-disk WAL encoding for a `Store`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFormat {
    /// Legacy v1 newline-delimited hex text records (`P\t<hex>\t<hex>\n`).
    LegacyHexV1,
    /// Binary length-prefixed frames with per-record IEEE CRC32 checksums.
    BinaryV2,
}

/// Telemetry collected during bounded-memory streaming WAL replay on `Store::open`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayStats {
    pub format: WalFormat,
    pub records_replayed: u64,
    pub bytes_replayed: u64,
    pub truncated_tail_bytes: u64,
    pub peak_frame_buffer_bytes: usize,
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

/// Incremental IEEE 802.3 CRC32 hasher for zero-copy streaming frame verification.
#[derive(Debug, Clone, Copy)]
pub struct Crc32Hasher {
    state: u32,
}

impl Crc32Hasher {
    pub fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        let mut crc = self.state;
        for &b in bytes {
            let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
            crc = (crc >> 8) ^ CRC32_TABLE[idx];
        }
        self.state = crc;
    }

    pub fn finalize(self) -> u32 {
        !self.state
    }
}

impl Default for Crc32Hasher {
    fn default() -> Self {
        Self::new()
    }
}

/// Computes the standard IEEE 802.3 CRC32 checksum over `bytes`.
pub fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = Crc32Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

type EntryMap = BTreeMap<Vec<u8>, Vec<u8>>;

pub struct Store {
    path: PathBuf,
    entries: EntryMap,
    wal: File,
    format: WalFormat,
    replay_stats: ReplayStats,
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

/// Reads up to `buf.len()` bytes from `reader`, returning fewer only on EOF.
fn read_exact_or_eof<R: Read>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0usize;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(total)
}

/// Streams BinaryV2 frames from `reader` (positioned immediately after `WAL_V2_MAGIC`)
/// using a single reusable scratch buffer (`O(max_record_size)` memory).
fn replay_binary_v2_stream<R: Read>(
    reader: &mut R,
    file_len: u64,
) -> io::Result<(EntryMap, u64, ReplayStats)> {
    let mut entries = BTreeMap::new();
    let mut offset = WAL_V2_MAGIC.len() as u64;
    let mut records_replayed = 0u64;
    let mut header = [0u8; FRAME_HEADER_LEN];
    let mut scratch: Vec<u8> = Vec::new();
    let mut peak_frame_buffer_bytes = FRAME_HEADER_LEN;

    loop {
        let n_hdr = read_exact_or_eof(reader, &mut header)?;
        if n_hdr == 0 {
            break;
        }
        if n_hdr < FRAME_HEADER_LEN {
            // Incomplete header at the tail of the WAL: truncate cleanly to `offset`.
            break;
        }

        let op = header[0];
        let key_len =
            u32::from_le_bytes(header[1..5].try_into().expect("4-byte key_len slice")) as usize;
        let val_len =
            u32::from_le_bytes(header[5..9].try_into().expect("4-byte val_len slice")) as usize;

        if op != OP_PUT && op != OP_DELETE {
            return Err(invalid("invalid binary WAL opcode"));
        }
        if key_len == 0 || key_len > MAX_FIELD || val_len > MAX_FIELD {
            return Err(invalid("invalid binary WAL field length"));
        }
        if op == OP_DELETE && val_len != 0 {
            return Err(invalid("delete WAL record must have zero-length value"));
        }

        let payload_len = key_len
            .checked_add(val_len)
            .ok_or_else(|| invalid("binary WAL payload length overflow"))?;
        let body_len = payload_len
            .checked_add(FRAME_CRC_LEN)
            .ok_or_else(|| invalid("binary WAL frame length overflow"))?;
        let frame_len = FRAME_HEADER_LEN
            .checked_add(body_len)
            .ok_or_else(|| invalid("binary WAL total frame length overflow"))?;

        // Bound scratch allocation to a single frame instead of reading the whole WAL.
        scratch.resize(body_len, 0);
        peak_frame_buffer_bytes = peak_frame_buffer_bytes.max(FRAME_HEADER_LEN + scratch.len());

        let n_body = read_exact_or_eof(reader, &mut scratch)?;
        if n_body < body_len {
            // Torn final frame payload or CRC: truncate cleanly to `offset`.
            break;
        }

        let expected_crc = u32::from_le_bytes(
            scratch[payload_len..body_len]
                .try_into()
                .expect("4-byte crc32 slice"),
        );
        let mut hasher = Crc32Hasher::new();
        hasher.update(&header);
        hasher.update(&scratch[..payload_len]);
        let actual_crc = hasher.finalize();
        if actual_crc != expected_crc {
            return Err(invalid("binary WAL record CRC32 checksum mismatch"));
        }

        let key = scratch[..key_len].to_vec();
        match op {
            OP_PUT => {
                let value = scratch[key_len..payload_len].to_vec();
                entries.insert(key, value);
            }
            OP_DELETE => {
                entries.remove(&key);
            }
            _ => unreachable!(),
        }

        offset = offset
            .checked_add(frame_len as u64)
            .ok_or_else(|| invalid("binary WAL byte offset overflow"))?;
        records_replayed += 1;
    }

    let truncated_tail_bytes = file_len.saturating_sub(offset);
    let stats = ReplayStats {
        format: WalFormat::BinaryV2,
        records_replayed,
        bytes_replayed: offset,
        truncated_tail_bytes,
        peak_frame_buffer_bytes,
    };
    Ok((entries, offset, stats))
}

fn is_legacy_v1_prefix(head: &[u8]) -> bool {
    match head {
        [] => false,
        [b'P'] | [b'D'] => true,
        [b'P', b'\t', ..] | [b'D', b'\t', ..] => true,
        _ => false,
    }
}

/// Streams LegacyHexV1 newline-delimited hex records using bounded per-line reads.
fn replay_legacy_hex_v1_stream<R: BufRead>(
    reader: &mut R,
    file_len: u64,
) -> io::Result<(EntryMap, u64, ReplayStats)> {
    let mut entries = BTreeMap::new();
    let mut valid_end = 0u64;
    let mut records_replayed = 0u64;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut peak_frame_buffer_bytes = 0usize;

    loop {
        line_buf.clear();
        let mut limited = reader.by_ref().take((MAX_LEGACY_LINE_BYTES + 1) as u64);
        let n = limited.read_until(b'\n', &mut line_buf)?;
        if n == 0 {
            break;
        }
        if line_buf.len() > MAX_LEGACY_LINE_BYTES {
            return Err(invalid("legacy WAL line exceeds maximum allowed length"));
        }
        peak_frame_buffer_bytes = peak_frame_buffer_bytes.max(line_buf.len());

        if !line_buf.ends_with(b"\n") {
            // Incomplete trailing line without terminating newline: truncate to `valid_end`.
            break;
        }

        let trimmed = &line_buf[..line_buf.len() - 1];
        let trimmed = trimmed.strip_suffix(b"\r").unwrap_or(trimmed);
        let line = std::str::from_utf8(trimmed).map_err(|_| invalid("non-UTF8 WAL"))?;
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

        valid_end = valid_end
            .checked_add(n as u64)
            .ok_or_else(|| invalid("legacy WAL byte offset overflow"))?;
        records_replayed += 1;
    }

    let truncated_tail_bytes = file_len.saturating_sub(valid_end);
    let stats = ReplayStats {
        format: WalFormat::LegacyHexV1,
        records_replayed,
        bytes_replayed: valid_end,
        truncated_tail_bytes,
        peak_frame_buffer_bytes,
    };
    Ok((entries, valid_end, stats))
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

        let file_len = wal.metadata()?.len();

        let (entries, format, replay_stats) = if file_len == 0 {
            wal.write_all(WAL_V2_MAGIC)?;
            wal.sync_all()?;
            if !existed {
                sync_parent_dir(&path)?;
            }
            (
                BTreeMap::new(),
                WalFormat::BinaryV2,
                ReplayStats {
                    format: WalFormat::BinaryV2,
                    records_replayed: 0,
                    bytes_replayed: WAL_V2_MAGIC.len() as u64,
                    truncated_tail_bytes: 0,
                    peak_frame_buffer_bytes: 0,
                },
            )
        } else {
            let mut head = [0u8; 8];
            let n_head = read_exact_or_eof(&mut wal, &mut head)?;
            if n_head == WAL_V2_MAGIC.len() && &head == WAL_V2_MAGIC {
                let mut reader = BufReader::with_capacity(STREAM_BUF_CAPACITY, &wal);
                let (entries, valid_end, stats) = replay_binary_v2_stream(&mut reader, file_len)?;
                drop(reader);
                if valid_end != file_len {
                    wal.set_len(valid_end)?;
                    wal.sync_data()?;
                }
                (entries, WalFormat::BinaryV2, stats)
            } else if is_legacy_v1_prefix(&head[..n_head]) {
                wal.seek(SeekFrom::Start(0))?;
                let mut reader = BufReader::with_capacity(STREAM_BUF_CAPACITY, &wal);
                let (entries, valid_end, stats) =
                    replay_legacy_hex_v1_stream(&mut reader, file_len)?;
                drop(reader);
                if valid_end != file_len {
                    wal.set_len(valid_end)?;
                    wal.sync_data()?;
                }
                (entries, WalFormat::LegacyHexV1, stats)
            } else {
                // Fail closed without modifying the file if magic header is corrupted or unrecognized.
                return Err(invalid("unrecognized or corrupted WAL header"));
            }
        };

        wal.seek(SeekFrom::End(0))?;
        Ok(Self {
            path,
            entries,
            wal,
            format,
            replay_stats,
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

    /// Returns telemetry from the streaming WAL replay performed when this `Store` was opened.
    pub fn replay_stats(&self) -> ReplayStats {
        self.replay_stats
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

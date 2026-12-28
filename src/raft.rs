//! Deterministic Raft consensus state machine (Ongaro & Ousterhout, 2014 Figure 2),
//! CRC32-checksummed durable Raft state persistence, replicated KV state machine,
//! discrete-event partition/crash/reorder cluster simulator, and continuous formal
//! consensus safety invariant verifier.
//!
//! Scope note: This module implements the core Raft consensus algorithm, durable
//! per-node Raft state persistence (`DKVR` v1), and deterministic multi-node
//! simulation/verification. Multi-node TCP Raft RPC transport and `InstallSnapshot`
//! log compaction streaming are scheduled for Phase 3 Month 3.

use crate::crc32;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

/// Unique node identifier within a Raft cluster.
pub type NodeId = u64;
/// Monotonically increasing Raft election term.
pub type Term = u64;
/// 1-indexed logical Raft log index (`0` denotes the empty sentinel entry).
pub type LogIndex = u64;

/// 8-byte magic header for durable CRC32-checksummed Raft hard-state + log files.
pub const RAFT_STATE_MAGIC: &[u8; 8] = b"DKVR\x00\x00\x00\x01";

const CMD_NOOP: u8 = 0;
const CMD_PUT: u8 = 1;
const CMD_DELETE: u8 = 2;
const MAX_RAFT_FIELD: usize = crate::MAX_FIELD;

/// Current role of a Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// Deterministic command replicated through the Raft log and applied to the KV state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvCommand {
    /// Leader no-op barrier appended upon election to commit prior-term entries safely.
    Noop,
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
}

/// Single entry in the Raft replicated log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub command: KvCommand,
}

/// Persistent Raft hard state (must survive crashes before responding to RPCs).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
}

/// `RequestVote` RPC arguments (Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteReq {
    pub term: Term,
    pub candidate_id: NodeId,
    pub last_log_index: LogIndex,
    pub last_log_term: Term,
}

/// `RequestVote` RPC reply (Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestVoteResp {
    pub term: Term,
    pub vote_granted: bool,
}

/// `AppendEntries` RPC arguments (Figure 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesReq {
    pub term: Term,
    pub leader_id: NodeId,
    pub prev_log_index: LogIndex,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: LogIndex,
}

/// `AppendEntries` RPC reply with Section 5.3 fast log conflict rollback hints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntriesResp {
    pub term: Term,
    pub success: bool,
    pub match_index: LogIndex,
    pub conflict_term: Option<Term>,
    pub conflict_index: LogIndex,
}

/// Raft RPC payload envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rpc {
    RequestVoteReq(RequestVoteReq),
    RequestVoteResp(RequestVoteResp),
    AppendEntriesReq(AppendEntriesReq),
    AppendEntriesResp(AppendEntriesResp),
}

/// Directed RPC message emitted by a `RaftNode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundMessage {
    pub from: NodeId,
    pub to: NodeId,
    pub rpc: Rpc,
}

/// Errors returned by client proposals or persistence failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftError {
    NotLeader { leader_hint: Option<NodeId> },
    InvalidCommand(String),
    Storage(String),
}

impl fmt::Display for RaftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftError::NotLeader { leader_hint } => {
                write!(f, "node is not leader (leader_hint={leader_hint:?})")
            }
            RaftError::InvalidCommand(msg) => write!(f, "invalid command: {msg}"),
            RaftError::Storage(msg) => write!(f, "raft storage error: {msg}"),
        }
    }
}

impl std::error::Error for RaftError {}

/// Storage abstraction for durable Raft hard state (`current_term`, `voted_for`, `log`).
pub trait RaftStorage {
    fn load(&self) -> io::Result<HardState>;
    fn save(&mut self, state: &HardState) -> io::Result<()>;
}

/// In-memory durable storage used by deterministic crash/restart simulations.
#[derive(Debug, Clone, Default)]
pub struct MemoryRaftStorage {
    state: HardState,
}

impl MemoryRaftStorage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> HardState {
        self.state.clone()
    }
}

impl RaftStorage for MemoryRaftStorage {
    fn load(&self) -> io::Result<HardState> {
        Ok(self.state.clone())
    }

    fn save(&mut self, state: &HardState) -> io::Result<()> {
        self.state = state.clone();
        Ok(())
    }
}

/// Atomic CRC32-checksummed on-disk Raft hard-state & log storage (`DKVR` v1).
///
/// Writes to `<path>.tmp`, calls `sync_all()`, atomically renames over `<path>`,
/// and calls `sync_all()` on the parent directory so power-loss recovery is atomic.
#[derive(Debug, Clone)]
pub struct FileRaftStorage {
    path: PathBuf,
}

impl FileRaftStorage {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_path_buf(),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl RaftStorage for FileRaftStorage {
    fn load(&self) -> io::Result<HardState> {
        if !self.path.exists() {
            return Ok(HardState::default());
        }
        let raw = fs::read(&self.path)?;
        if raw.is_empty() {
            return Ok(HardState::default());
        }
        decode_hard_state(&raw)
    }

    fn save(&mut self, state: &HardState) -> io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let encoded = encode_hard_state(state)?;
        let tmp_path = temp_path_for(&self.path);
        {
            let mut tmp = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)?;
            tmp.write_all(&encoded)?;
            tmp.sync_all()?;
        }
        fs::rename(&tmp_path, &self.path)?;
        sync_parent_dir(&self.path)?;
        Ok(())
    }
}

fn temp_path_for(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".tmp");
    PathBuf::from(name)
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let dir = File::open(parent)?;
    dir.sync_all()
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// Encodes `HardState` into a self-verifying `DKVR` v1 binary image with trailing IEEE CRC32.
pub fn encode_hard_state(state: &HardState) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(64 + state.log.len() * 32);
    buf.extend_from_slice(RAFT_STATE_MAGIC);
    buf.extend_from_slice(&state.current_term.to_le_bytes());
    match state.voted_for {
        Some(id) => {
            buf.push(1);
            buf.extend_from_slice(&id.to_le_bytes());
        }
        None => {
            buf.push(0);
            buf.extend_from_slice(&0u64.to_le_bytes());
        }
    }
    let count = u32::try_from(state.log.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "raft log exceeds u32::MAX"))?;
    buf.extend_from_slice(&count.to_le_bytes());
    for (pos, entry) in state.log.iter().enumerate() {
        let expected_index = (pos as u64) + 1;
        if entry.index != expected_index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "non-contiguous raft log index: expected {expected_index}, got {}",
                    entry.index
                ),
            ));
        }
        buf.extend_from_slice(&entry.term.to_le_bytes());
        buf.extend_from_slice(&entry.index.to_le_bytes());
        match &entry.command {
            KvCommand::Noop => {
                buf.push(CMD_NOOP);
                buf.extend_from_slice(&0u32.to_le_bytes());
                buf.extend_from_slice(&0u32.to_le_bytes());
            }
            KvCommand::Put { key, value } => {
                if key.is_empty() || key.len() > MAX_RAFT_FIELD || value.len() > MAX_RAFT_FIELD {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "raft put key/value exceeds bounds",
                    ));
                }
                buf.push(CMD_PUT);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(&(value.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(value);
            }
            KvCommand::Delete { key } => {
                if key.is_empty() || key.len() > MAX_RAFT_FIELD {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "raft delete key exceeds bounds",
                    ));
                }
                buf.push(CMD_DELETE);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(&0u32.to_le_bytes());
                buf.extend_from_slice(key);
            }
        }
    }
    let checksum = crc32(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    Ok(buf)
}

/// Decodes and validates a `DKVR` v1 binary image, failing closed on any truncation or CRC mismatch.
pub fn decode_hard_state(raw: &[u8]) -> io::Result<HardState> {
    // 8 magic + 8 term + 1 has_vote + 8 voted_for + 4 entry_count + 4 crc = 33 bytes minimum.
    if raw.len() < 33 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft state file truncated",
        ));
    }
    if &raw[..8] != RAFT_STATE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid raft state magic header",
        ));
    }
    let payload_end = raw.len() - 4;
    let stored_crc = u32::from_le_bytes([
        raw[payload_end],
        raw[payload_end + 1],
        raw[payload_end + 2],
        raw[payload_end + 3],
    ]);
    let computed_crc = crc32(&raw[..payload_end]);
    if stored_crc != computed_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("raft state CRC32 mismatch: stored={stored_crc:#x} computed={computed_crc:#x}"),
        ));
    }

    let payload = &raw[..payload_end];
    let mut cursor = 8usize;
    let current_term = read_u64(payload, &mut cursor)?;
    let has_vote = read_u8(payload, &mut cursor)?;
    let voted_raw = read_u64(payload, &mut cursor)?;
    let voted_for = match has_vote {
        0 => None,
        1 => Some(voted_raw),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid raft voted_for flag",
            ));
        }
    };
    let count = read_u32(payload, &mut cursor)? as usize;
    let mut log = Vec::with_capacity(count.min(4096));
    for i in 0..count {
        let term = read_u64(payload, &mut cursor)?;
        let index = read_u64(payload, &mut cursor)?;
        let expected_index = (i as u64) + 1;
        if index != expected_index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("corrupt raft log index: expected {expected_index}, got {index}"),
            ));
        }
        let kind = read_u8(payload, &mut cursor)?;
        let key_len = read_u32(payload, &mut cursor)? as usize;
        let val_len = read_u32(payload, &mut cursor)? as usize;
        if key_len > MAX_RAFT_FIELD || val_len > MAX_RAFT_FIELD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "raft entry payload exceeds MAX_FIELD",
            ));
        }
        let command = match kind {
            CMD_NOOP => {
                if key_len != 0 || val_len != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "raft noop entry has non-zero payload",
                    ));
                }
                KvCommand::Noop
            }
            CMD_PUT => {
                if key_len == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "raft put entry has empty key",
                    ));
                }
                let key = read_slice(payload, &mut cursor, key_len)?.to_vec();
                let value = read_slice(payload, &mut cursor, val_len)?.to_vec();
                KvCommand::Put { key, value }
            }
            CMD_DELETE => {
                if key_len == 0 || val_len != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid raft delete entry lengths",
                    ));
                }
                let key = read_slice(payload, &mut cursor, key_len)?.to_vec();
                KvCommand::Delete { key }
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown raft command tag",
                ));
            }
        };
        log.push(LogEntry {
            term,
            index,
            command,
        });
    }
    if cursor != payload.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing unparsed bytes in raft state payload",
        ));
    }
    Ok(HardState {
        current_term,
        voted_for,
        log,
    })
}

fn read_u8(buf: &[u8], cursor: &mut usize) -> io::Result<u8> {
    if *cursor >= buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected EOF reading u8",
        ));
    }
    let val = buf[*cursor];
    *cursor += 1;
    Ok(val)
}

fn read_u32(buf: &[u8], cursor: &mut usize) -> io::Result<u32> {
    let slice = read_slice(buf, cursor, 4)?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64(buf: &[u8], cursor: &mut usize) -> io::Result<u64> {
    let slice = read_slice(buf, cursor, 8)?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn read_slice<'a>(buf: &'a [u8], cursor: &mut usize, len: usize) -> io::Result<&'a [u8]> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "cursor overflow"))?;
    if end > buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected EOF in raft state",
        ));
    }
    let slice = &buf[*cursor..end];
    *cursor = end;
    Ok(slice)
}

/// Deterministic SplitMix64 PRNG so every Raft election timeout and fault trace is reproducible.
#[derive(Debug, Clone)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(0x9E37_79B9_7F4A_7C15),
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn gen_range_u64(&mut self, min_inclusive: u64, max_inclusive: u64) -> u64 {
        if min_inclusive >= max_inclusive {
            return min_inclusive;
        }
        let span = max_inclusive - min_inclusive + 1;
        min_inclusive + (self.next_u64() % span)
    }
}

/// Configuration for a single `RaftNode`.
#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub election_timeout_min_ticks: u64,
    pub election_timeout_max_ticks: u64,
    pub heartbeat_interval_ticks: u64,
    pub max_entries_per_append: usize,
    /// When `true` (default, Raft Section 8), newly elected leaders append a `KvCommand::Noop`
    /// in their current term so prior-term committed entries can be safely advanced promptly.
    /// Can be disabled in tests to exercise Figure 8 commit deferral directly.
    pub append_noop_on_election: bool,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            election_timeout_min_ticks: 10,
            election_timeout_max_ticks: 22,
            heartbeat_interval_ticks: 3,
            max_entries_per_append: 64,
            append_noop_on_election: true,
        }
    }
}

/// Applied log event recorded by a node's deterministic KV state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedEntry {
    pub index: LogIndex,
    pub term: Term,
    pub command: KvCommand,
}

/// Pure tick-driven Raft consensus node coupled with a deterministic KV state machine.
pub struct RaftNode<S: RaftStorage> {
    id: NodeId,
    peers: Vec<NodeId>,
    config: RaftConfig,
    storage: S,
    rng: DeterministicRng,

    // Persistent Raft state (always persisted before responding to RPCs).
    hard: HardState,

    // Volatile Raft state on all servers.
    role: Role,
    leader_id: Option<NodeId>,
    commit_index: LogIndex,
    last_applied: LogIndex,

    // Election and heartbeat tick timers.
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes_received: BTreeSet<NodeId>,

    // Volatile leader state (reinitialized after every election).
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,

    // Outbound RPC queue drained by transport/simulator.
    outbox: VecDeque<OutboundMessage>,

    // Deterministic replicated KV state machine and apply history.
    kv: BTreeMap<Vec<u8>, Vec<u8>>,
    applied_history: Vec<AppliedEntry>,
}

impl<S: RaftStorage> RaftNode<S> {
    /// Creates or recovers a `RaftNode` by loading persisted `HardState` from `storage`.
    pub fn new(
        id: NodeId,
        all_nodes: &[NodeId],
        config: RaftConfig,
        storage: S,
        rng_seed: u64,
    ) -> io::Result<Self> {
        let hard = storage.load()?;
        let peers: Vec<NodeId> = all_nodes.iter().copied().filter(|&n| n != id).collect();
        let mut rng = DeterministicRng::new(rng_seed ^ id.wrapping_mul(0x517C_C1B7_2722_0A95));
        let election_timeout = rng.gen_range_u64(
            config.election_timeout_min_ticks,
            config.election_timeout_max_ticks,
        );
        Ok(Self {
            id,
            peers,
            config,
            storage,
            rng,
            hard,
            role: Role::Follower,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            votes_received: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            outbox: VecDeque::new(),
            kv: BTreeMap::new(),
            applied_history: Vec::new(),
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> Term {
        self.hard.current_term
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.hard.voted_for
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    pub fn log(&self) -> &[LogEntry] {
        &self.hard.log
    }

    pub fn last_log_index(&self) -> LogIndex {
        self.hard.log.last().map_or(0, |e| e.index)
    }

    pub fn last_log_term(&self) -> Term {
        self.hard.log.last().map_or(0, |e| e.term)
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        let pos = usize::try_from(index - 1).ok()?;
        self.hard.log.get(pos).map(|e| e.term)
    }

    pub fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        let pos = usize::try_from(index - 1).ok()?;
        self.hard.log.get(pos)
    }

    pub fn kv_state(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.kv
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.kv.get(key).map(Vec::as_slice)
    }

    pub fn applied_history(&self) -> &[AppliedEntry] {
        &self.applied_history
    }

    pub fn storage(&self) -> &S {
        &self.storage
    }

    pub fn drain_outbox(&mut self) -> Vec<OutboundMessage> {
        self.outbox.drain(..).collect()
    }

    fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    fn quorum(&self) -> usize {
        (self.cluster_size() / 2) + 1
    }

    fn persist(&mut self) -> io::Result<()> {
        self.storage.save(&self.hard)
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = self.rng.gen_range_u64(
            self.config.election_timeout_min_ticks,
            self.config.election_timeout_max_ticks,
        );
    }

    /// Advances the node's logical clock by one tick.
    pub fn tick(&mut self) -> io::Result<()> {
        match self.role {
            Role::Follower | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    self.start_election()?;
                }
            }
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.config.heartbeat_interval_ticks {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append_entries();
                }
            }
        }
        Ok(())
    }

    /// Forces an immediate election timeout (useful in deterministic tests).
    pub fn trigger_election(&mut self) -> io::Result<()> {
        self.start_election()
    }

    fn start_election(&mut self) -> io::Result<()> {
        self.hard.current_term += 1;
        self.hard.voted_for = Some(self.id);
        self.role = Role::Candidate;
        self.leader_id = None;
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.reset_election_timer();
        self.persist()?;

        if self.votes_received.len() >= self.quorum() {
            self.become_leader()?;
            return Ok(());
        }

        let req = RequestVoteReq {
            term: self.hard.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        for &peer in &self.peers {
            self.outbox.push_back(OutboundMessage {
                from: self.id,
                to: peer,
                rpc: Rpc::RequestVoteReq(req.clone()),
            });
        }
        Ok(())
    }

    fn become_leader(&mut self) -> io::Result<()> {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.votes_received.clear();

        if self.config.append_noop_on_election {
            let entry = LogEntry {
                term: self.hard.current_term,
                index: self.last_log_index() + 1,
                command: KvCommand::Noop,
            };
            self.hard.log.push(entry);
            self.persist()?;
        }

        let next_idx = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &peer in &self.peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }
        self.match_index.insert(self.id, self.last_log_index());

        self.maybe_advance_commit_index();
        self.broadcast_append_entries();
        Ok(())
    }

    fn step_down(&mut self, new_term: Term) -> io::Result<()> {
        self.hard.current_term = new_term;
        self.hard.voted_for = None;
        self.role = Role::Follower;
        self.leader_id = None;
        self.votes_received.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.persist()
    }

    /// Submits a client command to a Raft leader, appending it durably to the leader's log
    /// and queueing `AppendEntries` replication RPCs to all followers.
    pub fn propose(&mut self, command: KvCommand) -> Result<LogIndex, RaftError> {
        if self.role != Role::Leader {
            return Err(RaftError::NotLeader {
                leader_hint: self.leader_id,
            });
        }
        match &command {
            KvCommand::Put { key, value } => {
                if key.is_empty() || key.len() > MAX_RAFT_FIELD || value.len() > MAX_RAFT_FIELD {
                    return Err(RaftError::InvalidCommand(
                        "put key/value violates field bounds".to_string(),
                    ));
                }
            }
            KvCommand::Delete { key } => {
                if key.is_empty() || key.len() > MAX_RAFT_FIELD {
                    return Err(RaftError::InvalidCommand(
                        "delete key violates field bounds".to_string(),
                    ));
                }
            }
            KvCommand::Noop => {}
        }

        let index = self.last_log_index() + 1;
        self.hard.log.push(LogEntry {
            term: self.hard.current_term,
            index,
            command,
        });
        self.persist()
            .map_err(|e| RaftError::Storage(e.to_string()))?;
        self.match_index.insert(self.id, index);
        self.maybe_advance_commit_index();
        self.broadcast_append_entries();
        Ok(index)
    }

    fn broadcast_append_entries(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let peers = self.peers.clone();
        for peer in peers {
            self.send_append_entries_to(peer);
        }
    }

    fn send_append_entries_to(&mut self, peer: NodeId) {
        let next_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or(self.last_log_index() + 1)
            .max(1);
        let prev_log_index = next_idx - 1;
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);

        let start_pos = usize::try_from(prev_log_index).unwrap_or(self.hard.log.len());
        let entries = if start_pos < self.hard.log.len() {
            let end_pos = (start_pos + self.config.max_entries_per_append).min(self.hard.log.len());
            self.hard.log[start_pos..end_pos].to_vec()
        } else {
            Vec::new()
        };

        self.outbox.push_back(OutboundMessage {
            from: self.id,
            to: peer,
            rpc: Rpc::AppendEntriesReq(AppendEntriesReq {
                term: self.hard.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            }),
        });
    }

    /// Processes a single incoming RPC message from `from`.
    pub fn handle_rpc(&mut self, from: NodeId, rpc: Rpc) -> io::Result<()> {
        match rpc {
            Rpc::RequestVoteReq(req) => self.handle_request_vote_req(from, req),
            Rpc::RequestVoteResp(resp) => self.handle_request_vote_resp(from, resp),
            Rpc::AppendEntriesReq(req) => self.handle_append_entries_req(from, req),
            Rpc::AppendEntriesResp(resp) => self.handle_append_entries_resp(from, resp),
        }
    }

    fn handle_request_vote_req(&mut self, from: NodeId, req: RequestVoteReq) -> io::Result<()> {
        if req.term > self.hard.current_term {
            self.step_down(req.term)?;
        }

        let vote_granted = if req.term < self.hard.current_term {
            false
        } else {
            let can_vote =
                self.hard.voted_for.is_none() || self.hard.voted_for == Some(req.candidate_id);
            let my_last_term = self.last_log_term();
            let my_last_index = self.last_log_index();
            let log_up_to_date = req.last_log_term > my_last_term
                || (req.last_log_term == my_last_term && req.last_log_index >= my_last_index);
            if can_vote && log_up_to_date {
                self.hard.voted_for = Some(req.candidate_id);
                self.reset_election_timer();
                self.persist()?;
                true
            } else {
                false
            }
        };

        self.outbox.push_back(OutboundMessage {
            from: self.id,
            to: from,
            rpc: Rpc::RequestVoteResp(RequestVoteResp {
                term: self.hard.current_term,
                vote_granted,
            }),
        });
        Ok(())
    }

    fn handle_request_vote_resp(&mut self, from: NodeId, resp: RequestVoteResp) -> io::Result<()> {
        if resp.term > self.hard.current_term {
            self.step_down(resp.term)?;
            return Ok(());
        }
        if self.role != Role::Candidate || resp.term != self.hard.current_term {
            return Ok(());
        }
        if resp.vote_granted {
            self.votes_received.insert(from);
            if self.votes_received.len() >= self.quorum() {
                self.become_leader()?;
            }
        }
        Ok(())
    }

    fn handle_append_entries_req(&mut self, from: NodeId, req: AppendEntriesReq) -> io::Result<()> {
        if req.term > self.hard.current_term {
            self.step_down(req.term)?;
        }

        if req.term < self.hard.current_term {
            self.outbox.push_back(OutboundMessage {
                from: self.id,
                to: from,
                rpc: Rpc::AppendEntriesResp(AppendEntriesResp {
                    term: self.hard.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: 0,
                }),
            });
            return Ok(());
        }

        // Valid leader for current_term: step down if candidate and reset election timer.
        if self.role == Role::Candidate {
            self.role = Role::Follower;
            self.votes_received.clear();
        }
        self.leader_id = Some(req.leader_id);
        self.reset_election_timer();

        // Consistency check on prev_log_index / prev_log_term.
        if req.prev_log_index > self.last_log_index() {
            self.outbox.push_back(OutboundMessage {
                from: self.id,
                to: from,
                rpc: Rpc::AppendEntriesResp(AppendEntriesResp {
                    term: self.hard.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: self.last_log_index() + 1,
                }),
            });
            return Ok(());
        }

        if req.prev_log_index > 0 {
            let local_prev_term = self.term_at(req.prev_log_index).unwrap_or(0);
            if local_prev_term != req.prev_log_term {
                // Find the first index in the conflicting term for fast backup (Section 5.3).
                let mut first_conflict = req.prev_log_index;
                while first_conflict > 1
                    && self.term_at(first_conflict - 1) == Some(local_prev_term)
                {
                    first_conflict -= 1;
                }
                self.outbox.push_back(OutboundMessage {
                    from: self.id,
                    to: from,
                    rpc: Rpc::AppendEntriesResp(AppendEntriesResp {
                        term: self.hard.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term: Some(local_prev_term),
                        conflict_index: first_conflict,
                    }),
                });
                return Ok(());
            }
        }

        // AppendEntries Rules 3 & 4 (Figure 2): truncate ONLY upon an actual term conflict so
        // delayed/reordered shorter AppendEntries RPCs never discard valid suffix entries.
        let mut modified = false;
        let last_new_index = req
            .entries
            .last()
            .map_or(req.prev_log_index, |entry| entry.index);

        for entry in req.entries {
            let expected_pos = usize::try_from(entry.index.saturating_sub(1)).unwrap_or(usize::MAX);
            if expected_pos < self.hard.log.len() {
                if self.hard.log[expected_pos].term != entry.term {
                    self.hard.log.truncate(expected_pos);
                    self.hard.log.push(entry);
                    modified = true;
                }
            } else if expected_pos == self.hard.log.len() {
                self.hard.log.push(entry);
                modified = true;
            }
        }

        if modified {
            self.persist()?;
        }

        if req.leader_commit > self.commit_index {
            // Note: we cap by `last_log_index()` (which is >= last_new_index because prev_log
            // matched and all entries through last_new_index are now aligned with the leader).
            let candidate_commit = req.leader_commit.min(self.last_log_index());
            if candidate_commit > self.commit_index {
                self.commit_index = candidate_commit;
                self.apply_committed();
            }
        }

        self.outbox.push_back(OutboundMessage {
            from: self.id,
            to: from,
            rpc: Rpc::AppendEntriesResp(AppendEntriesResp {
                term: self.hard.current_term,
                success: true,
                match_index: last_new_index,
                conflict_term: None,
                conflict_index: 0,
            }),
        });
        Ok(())
    }

    fn handle_append_entries_resp(
        &mut self,
        from: NodeId,
        resp: AppendEntriesResp,
    ) -> io::Result<()> {
        if resp.term > self.hard.current_term {
            self.step_down(resp.term)?;
            return Ok(());
        }
        if self.role != Role::Leader || resp.term != self.hard.current_term {
            return Ok(());
        }

        if resp.success {
            let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
            if resp.match_index > prev_match {
                self.match_index.insert(from, resp.match_index);
                self.next_index.insert(from, resp.match_index + 1);
            }
            self.maybe_advance_commit_index();
            // If peer still lags behind leader's log, pipeline the next chunk immediately.
            let next_for_peer = self.next_index.get(&from).copied().unwrap_or(1);
            if next_for_peer <= self.last_log_index() {
                self.send_append_entries_to(from);
            }
        } else {
            // Fast log rollback using conflict_term / conflict_index.
            let new_next = match resp.conflict_term {
                Some(ct) => {
                    let last_of_ct = self
                        .hard
                        .log
                        .iter()
                        .rev()
                        .find(|e| e.term == ct)
                        .map(|e| e.index);
                    match last_of_ct {
                        Some(idx) => idx + 1,
                        None => resp.conflict_index.max(1),
                    }
                }
                None => resp.conflict_index.max(1),
            };
            self.next_index.insert(from, new_next);
            self.send_append_entries_to(from);
        }
        Ok(())
    }

    /// Figure 2 / Figure 8 commit advancement: a leader ONLY advances `commit_index` to an index `N`
    /// replicated on a majority of servers whose `log[N].term == current_term`.
    fn maybe_advance_commit_index(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let mut matches: Vec<LogIndex> = self.match_index.values().copied().collect();
        if matches.len() < self.quorum() {
            return;
        }
        matches.sort_unstable_by(|a, b| b.cmp(a));
        let quorum_match = matches[self.quorum() - 1];
        if quorum_match > self.commit_index
            && self.term_at(quorum_match) == Some(self.hard.current_term)
        {
            self.commit_index = quorum_match;
            self.apply_committed();
        }
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let pos = usize::try_from(self.last_applied - 1).expect("index fits usize");
            let entry = self.hard.log[pos].clone();
            match &entry.command {
                KvCommand::Noop => {}
                KvCommand::Put { key, value } => {
                    self.kv.insert(key.clone(), value.clone());
                }
                KvCommand::Delete { key } => {
                    self.kv.remove(key);
                }
            }
            self.applied_history.push(AppliedEntry {
                index: entry.index,
                term: entry.term,
                command: entry.command,
            });
        }
    }
}

/// Network fault model for the deterministic discrete-event `ClusterSim`.
#[derive(Debug, Clone)]
pub struct NetworkFaultConfig {
    /// Probability of dropping a message in parts per million (`0..=1_000_000`).
    pub drop_rate_ppm: u32,
    /// Probability of duplicating a delivered message in parts per million (`0..=1_000_000`).
    pub duplicate_rate_ppm: u32,
    /// Minimum delivery delay in simulation ticks (must be >= 1).
    pub min_delay_ticks: u64,
    /// Maximum delivery delay in simulation ticks (enables deterministic reordering when > min).
    pub max_delay_ticks: u64,
}

impl Default for NetworkFaultConfig {
    fn default() -> Self {
        Self {
            drop_rate_ppm: 0,
            duplicate_rate_ppm: 0,
            min_delay_ticks: 1,
            max_delay_ticks: 1,
        }
    }
}

#[derive(Debug, Clone)]
struct ScheduledMessage {
    deliver_at: u64,
    seq: u64,
    msg: OutboundMessage,
}

/// Formal consensus safety invariant violation record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvariantViolation {
    pub tick: u64,
    pub invariant: &'static str,
    pub detail: String,
}

/// Continuous formal consensus invariant checker (Raft Figure 3).
#[derive(Debug, Clone, Default)]
pub struct SafetyOracle {
    /// Election Safety: at most one leader per term.
    elected_leaders: BTreeMap<Term, NodeId>,
    /// Leader Append-Only: observed `(index -> term)` prefix for `(term, leader_id)`.
    leader_log_prefixes: BTreeMap<(Term, NodeId), Vec<Term>>,
    /// Committed entries observed on any node: `index -> (term, command)`.
    committed_entries: BTreeMap<LogIndex, (Term, KvCommand)>,
    /// State Machine Safety: applied `(term, command)` per log index across all nodes.
    applied_entries: BTreeMap<LogIndex, (Term, KvCommand)>,
    /// Total invariant checks executed across simulation ticks.
    pub checks_performed: u64,
    pub violations: Vec<InvariantViolation>,
}

impl SafetyOracle {
    pub fn check(&mut self, tick: u64, nodes: &BTreeMap<NodeId, RaftNode<MemoryRaftStorage>>) {
        self.checks_performed += 1;

        // 1. Election Safety & 2. Leader Append-Only
        for (&id, node) in nodes {
            if node.role() == Role::Leader {
                let term = node.current_term();
                if let Some(&prev_leader) = self.elected_leaders.get(&term) {
                    if prev_leader != id {
                        self.violations.push(InvariantViolation {
                            tick,
                            invariant: "ElectionSafety",
                            detail: format!(
                                "term {term} elected multiple leaders: {prev_leader} and {id}"
                            ),
                        });
                    }
                } else {
                    self.elected_leaders.insert(term, id);
                }

                let cur_terms: Vec<Term> = node.log().iter().map(|e| e.term).collect();
                let key = (term, id);
                if let Some(prev_terms) = self.leader_log_prefixes.get(&key) {
                    if cur_terms.len() < prev_terms.len()
                        || cur_terms[..prev_terms.len()] != prev_terms[..]
                    {
                        self.violations.push(InvariantViolation {
                            tick,
                            invariant: "LeaderAppendOnly",
                            detail: format!(
                                "leader {id} in term {term} modified or truncated its own log"
                            ),
                        });
                    }
                }
                self.leader_log_prefixes.insert(key, cur_terms);
            }
        }

        // 3. Log Matching across every pair of live nodes.
        let live_nodes: Vec<&RaftNode<MemoryRaftStorage>> = nodes.values().collect();
        for i in 0..live_nodes.len() {
            for j in (i + 1)..live_nodes.len() {
                let a = live_nodes[i];
                let b = live_nodes[j];
                let shared_len = a.log().len().min(b.log().len());
                // Find highest shared index with matching term, then verify entire prefix matches.
                let mut highest_match: Option<usize> = None;
                for pos in (0..shared_len).rev() {
                    if a.log()[pos].term == b.log()[pos].term {
                        highest_match = Some(pos);
                        break;
                    }
                }
                if let Some(limit) = highest_match {
                    for pos in 0..=limit {
                        if a.log()[pos] != b.log()[pos] {
                            self.violations.push(InvariantViolation {
                                tick,
                                invariant: "LogMatching",
                                detail: format!(
                                    "nodes {} and {} match at index {} (term {}) but diverge at index {}",
                                    a.id(),
                                    b.id(),
                                    limit + 1,
                                    a.log()[limit].term,
                                    pos + 1
                                ),
                            });
                            break;
                        }
                    }
                }
            }
        }

        // 4. Record committed entries and verify Leader Completeness.
        for node in nodes.values() {
            let commit_idx = node.commit_index();
            for idx in 1..=commit_idx {
                if let Some(entry) = node.entry_at(idx) {
                    let expected = (entry.term, entry.command.clone());
                    if let Some(existing) = self.committed_entries.get(&idx) {
                        if existing != &expected {
                            self.violations.push(InvariantViolation {
                                tick,
                                invariant: "LeaderCompleteness",
                                detail: format!(
                                    "conflicting committed entry at index {idx} on node {}",
                                    node.id()
                                ),
                            });
                        }
                    } else {
                        self.committed_entries.insert(idx, expected);
                    }
                }
            }
        }

        for node in nodes.values() {
            if node.role() == Role::Leader {
                for (&idx, (term, cmd)) in &self.committed_entries {
                    if node.current_term() >= *term {
                        match node.entry_at(idx) {
                            Some(e) if e.term == *term && &e.command == cmd => {}
                            _ => {
                                self.violations.push(InvariantViolation {
                                    tick,
                                    invariant: "LeaderCompleteness",
                                    detail: format!(
                                        "leader {} (term {}) missing committed entry at index {idx} (term {term})",
                                        node.id(),
                                        node.current_term()
                                    ),
                                });
                            }
                        }
                    }
                }
            }
        }

        // 5. State Machine Safety: no two servers apply different commands at the same index.
        for node in nodes.values() {
            for applied in node.applied_history() {
                let sig = (applied.term, applied.command.clone());
                if let Some(existing) = self.applied_entries.get(&applied.index) {
                    if existing != &sig {
                        self.violations.push(InvariantViolation {
                            tick,
                            invariant: "StateMachineSafety",
                            detail: format!(
                                "node {} applied divergent command at index {}",
                                node.id(),
                                applied.index
                            ),
                        });
                    }
                } else {
                    self.applied_entries.insert(applied.index, sig);
                }
            }
        }
    }
}

/// Deterministic discrete-event Raft cluster simulator with network partitions,
/// message drops/reordering, node crash/restart, and continuous `SafetyOracle` verification.
pub struct ClusterSim {
    all_ids: Vec<NodeId>,
    config: RaftConfig,
    seed: u64,
    nodes: BTreeMap<NodeId, RaftNode<MemoryRaftStorage>>,
    crashed_storage: BTreeMap<NodeId, MemoryRaftStorage>,
    blocked_links: BTreeSet<(NodeId, NodeId)>,
    faults: NetworkFaultConfig,
    rng: DeterministicRng,
    tick_now: u64,
    next_seq: u64,
    in_flight: Vec<ScheduledMessage>,
    pub messages_sent: u64,
    pub messages_delivered: u64,
    pub messages_dropped: u64,
    pub oracle: SafetyOracle,
}

impl ClusterSim {
    pub fn new(node_count: u64, config: RaftConfig, seed: u64) -> io::Result<Self> {
        let all_ids: Vec<NodeId> = (1..=node_count).collect();
        let mut nodes = BTreeMap::new();
        for &id in &all_ids {
            let node = RaftNode::new(id, &all_ids, config.clone(), MemoryRaftStorage::new(), seed)?;
            nodes.insert(id, node);
        }
        Ok(Self {
            all_ids,
            config,
            seed,
            nodes,
            crashed_storage: BTreeMap::new(),
            blocked_links: BTreeSet::new(),
            faults: NetworkFaultConfig::default(),
            rng: DeterministicRng::new(seed ^ 0xA5A5_5A5A_1234_5678),
            tick_now: 0,
            next_seq: 0,
            in_flight: Vec::new(),
            messages_sent: 0,
            messages_delivered: 0,
            messages_dropped: 0,
            oracle: SafetyOracle::default(),
        })
    }

    pub fn set_network_faults(&mut self, faults: NetworkFaultConfig) {
        self.faults = faults;
    }

    pub fn tick_now(&self) -> u64 {
        self.tick_now
    }

    pub fn node(&self, id: NodeId) -> Option<&RaftNode<MemoryRaftStorage>> {
        self.nodes.get(&id)
    }

    pub fn node_mut(&mut self, id: NodeId) -> Option<&mut RaftNode<MemoryRaftStorage>> {
        self.nodes.get_mut(&id)
    }

    pub fn is_crashed(&self, id: NodeId) -> bool {
        self.crashed_storage.contains_key(&id)
    }

    /// Partitions the cluster into mutually isolated node groups.
    pub fn partition_groups(&mut self, groups: &[&[NodeId]]) {
        self.blocked_links.clear();
        let mut group_of: BTreeMap<NodeId, usize> = BTreeMap::new();
        for (gi, members) in groups.iter().enumerate() {
            for &id in *members {
                group_of.insert(id, gi);
            }
        }
        for &a in &self.all_ids {
            for &b in &self.all_ids {
                if a != b && group_of.get(&a) != group_of.get(&b) {
                    self.blocked_links.insert((a, b));
                }
            }
        }
    }

    /// Removes all network partitions.
    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    /// Crashes `id`, discarding all volatile state while preserving only persisted `HardState`.
    pub fn crash_node(&mut self, id: NodeId) {
        if let Some(node) = self.nodes.remove(&id) {
            let persisted = node.storage().clone();
            self.crashed_storage.insert(id, persisted);
        }
    }

    /// Restarts a crashed node strictly from its persisted `MemoryRaftStorage`.
    pub fn restart_node(&mut self, id: NodeId) -> io::Result<()> {
        if let Some(storage) = self.crashed_storage.remove(&id) {
            let restart_seed = self.seed ^ self.tick_now.wrapping_mul(0x9E37_79B9);
            let node = RaftNode::new(
                id,
                &self.all_ids,
                self.config.clone(),
                storage,
                restart_seed,
            )?;
            self.nodes.insert(id, node);
        }
        Ok(())
    }

    /// Returns all currently live leaders (`(node_id, term)`).
    pub fn leaders(&self) -> Vec<(NodeId, Term)> {
        self.nodes
            .values()
            .filter(|n| n.role() == Role::Leader)
            .map(|n| (n.id(), n.current_term()))
            .collect()
    }

    /// Returns the leader with the highest term, if one exists.
    pub fn current_leader(&self) -> Option<NodeId> {
        self.leaders()
            .into_iter()
            .max_by_key(|&(_, term)| term)
            .map(|(id, _)| id)
    }

    /// Forces an immediate election on `node_id` and collects its outgoing `RequestVote` RPCs.
    pub fn trigger_election_on(&mut self, node_id: NodeId) -> io::Result<()> {
        if let Some(node) = self.nodes.get_mut(&node_id) {
            node.trigger_election()?;
        }
        self.collect_outboxes();
        Ok(())
    }

    /// Proposes a command directly to `node_id` and schedules its outgoing replication RPCs.
    pub fn propose_on(&mut self, node_id: NodeId, cmd: KvCommand) -> Result<LogIndex, RaftError> {
        let idx = match self.nodes.get_mut(&node_id) {
            Some(node) => node.propose(cmd)?,
            None => return Err(RaftError::NotLeader { leader_hint: None }),
        };
        self.collect_outboxes();
        Ok(idx)
    }

    /// Steps the entire cluster forward by one tick, delivering due messages and checking all
    /// formal consensus safety invariants.
    pub fn step(&mut self) -> io::Result<()> {
        self.tick_now += 1;

        // 1. Deliver messages scheduled for `tick_now` (in deterministic sequence order).
        let mut due = Vec::new();
        let mut remaining = Vec::new();
        for item in self.in_flight.drain(..) {
            if item.deliver_at <= self.tick_now {
                due.push(item);
            } else {
                remaining.push(item);
            }
        }
        self.in_flight = remaining;
        due.sort_by_key(|m| (m.deliver_at, m.seq));

        for item in due {
            let from = item.msg.from;
            let to = item.msg.to;
            if self.blocked_links.contains(&(from, to)) || !self.nodes.contains_key(&to) {
                self.messages_dropped += 1;
                continue;
            }
            if let Some(target) = self.nodes.get_mut(&to) {
                target.handle_rpc(from, item.msg.rpc)?;
                self.messages_delivered += 1;
            }
        }
        self.collect_outboxes();

        // 2. Tick all live nodes.
        let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        for id in ids {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.tick()?;
            }
        }
        self.collect_outboxes();

        // 3. Verify all five Raft safety invariants on every tick.
        self.oracle.check(self.tick_now, &self.nodes);
        Ok(())
    }

    /// Advances the simulation by `ticks` steps.
    pub fn run_ticks(&mut self, ticks: u64) -> io::Result<()> {
        for _ in 0..ticks {
            self.step()?;
        }
        Ok(())
    }

    /// Runs until a leader is elected among `allowed_nodes` (or `max_ticks` expires).
    pub fn wait_for_leader_in(
        &mut self,
        allowed_nodes: &[NodeId],
        max_ticks: u64,
    ) -> io::Result<Option<NodeId>> {
        for _ in 0..max_ticks {
            let candidate = self
                .leaders()
                .into_iter()
                .filter(|(id, _)| allowed_nodes.contains(id))
                .max_by_key(|&(_, term)| term)
                .map(|(id, _)| id);
            if candidate.is_some() {
                return Ok(candidate);
            }
            self.step()?;
        }
        Ok(None)
    }

    /// Runs until `node_id` has applied `index`, or returns `false` if `max_ticks` expires.
    pub fn wait_for_applied(
        &mut self,
        node_id: NodeId,
        index: LogIndex,
        max_ticks: u64,
    ) -> io::Result<bool> {
        for _ in 0..max_ticks {
            if let Some(node) = self.nodes.get(&node_id) {
                if node.last_applied() >= index {
                    return Ok(true);
                }
            }
            self.step()?;
        }
        Ok(false)
    }

    /// Runs until every live node has identical `kv_state` and `last_applied >= min_index`.
    pub fn wait_for_convergence(
        &mut self,
        min_index: LogIndex,
        max_ticks: u64,
    ) -> io::Result<bool> {
        for _ in 0..max_ticks {
            if self.all_live_nodes_converged(min_index) {
                return Ok(true);
            }
            self.step()?;
        }
        Ok(self.all_live_nodes_converged(min_index))
    }

    pub fn all_live_nodes_converged(&self, min_index: LogIndex) -> bool {
        let mut iter = self.nodes.values();
        let Some(first) = iter.next() else {
            return true;
        };
        if first.last_applied() < min_index {
            return false;
        }
        for other in iter {
            if other.last_applied() < min_index || other.kv_state() != first.kv_state() {
                return false;
            }
        }
        true
    }

    fn collect_outboxes(&mut self) {
        let mut drained = Vec::new();
        for node in self.nodes.values_mut() {
            drained.extend(node.drain_outbox());
        }
        for msg in drained {
            self.messages_sent += 1;
            if self.blocked_links.contains(&(msg.from, msg.to)) {
                self.messages_dropped += 1;
                continue;
            }
            if self.faults.drop_rate_ppm > 0
                && (self.rng.next_u64() % 1_000_000) < u64::from(self.faults.drop_rate_ppm)
            {
                self.messages_dropped += 1;
                continue;
            }
            let min_d = self.faults.min_delay_ticks.max(1);
            let max_d = self.faults.max_delay_ticks.max(min_d);
            let delay = self.rng.gen_range_u64(min_d, max_d);
            self.next_seq += 1;
            self.in_flight.push(ScheduledMessage {
                deliver_at: self.tick_now + delay,
                seq: self.next_seq,
                msg: msg.clone(),
            });

            if self.faults.duplicate_rate_ppm > 0
                && (self.rng.next_u64() % 1_000_000) < u64::from(self.faults.duplicate_rate_ppm)
            {
                let dup_delay = self.rng.gen_range_u64(min_d, max_d + 2);
                self.next_seq += 1;
                self.in_flight.push(ScheduledMessage {
                    deliver_at: self.tick_now + dup_delay,
                    seq: self.next_seq,
                    msg,
                });
            }
        }
    }
}

/// Summary of one deterministic Raft consensus verification scenario.
#[derive(Debug, Clone)]
pub struct ScenarioAudit {
    pub name: &'static str,
    pub passed: bool,
    pub ticks: u64,
    pub final_term: Term,
    pub committed_index: LogIndex,
    pub converged_keys: usize,
    pub messages_sent: u64,
    pub messages_dropped: u64,
    pub invariant_checks: u64,
    pub invariant_violations: usize,
}

/// Full reproducible Raft consensus audit report.
#[derive(Debug, Clone)]
pub struct RaftAuditReport {
    pub seed: u64,
    pub scenarios: Vec<ScenarioAudit>,
    pub disk_persistence_verified: bool,
    pub disk_bitflip_rejected: bool,
    pub total_invariant_checks: u64,
    pub total_invariant_violations: usize,
    pub all_passed: bool,
}

impl RaftAuditReport {
    pub fn to_json(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(2048);
        let _ = writeln!(out, "{{");
        let _ = writeln!(out, "  \"seed\": {},", self.seed);
        let _ = writeln!(
            out,
            "  \"disk_persistence_verified\": {},",
            self.disk_persistence_verified
        );
        let _ = writeln!(
            out,
            "  \"disk_bitflip_rejected\": {},",
            self.disk_bitflip_rejected
        );
        let _ = writeln!(
            out,
            "  \"total_invariant_checks\": {},",
            self.total_invariant_checks
        );
        let _ = writeln!(
            out,
            "  \"total_invariant_violations\": {},",
            self.total_invariant_violations
        );
        let _ = writeln!(out, "  \"all_passed\": {},", self.all_passed);
        let _ = writeln!(out, "  \"scenarios\": [");
        for (i, s) in self.scenarios.iter().enumerate() {
            let comma = if i + 1 == self.scenarios.len() {
                ""
            } else {
                ","
            };
            let _ = writeln!(out, "    {{");
            let _ = writeln!(out, "      \"name\": \"{}\",", s.name);
            let _ = writeln!(out, "      \"passed\": {},", s.passed);
            let _ = writeln!(out, "      \"ticks\": {},", s.ticks);
            let _ = writeln!(out, "      \"final_term\": {},", s.final_term);
            let _ = writeln!(out, "      \"committed_index\": {},", s.committed_index);
            let _ = writeln!(out, "      \"converged_keys\": {},", s.converged_keys);
            let _ = writeln!(out, "      \"messages_sent\": {},", s.messages_sent);
            let _ = writeln!(out, "      \"messages_dropped\": {},", s.messages_dropped);
            let _ = writeln!(out, "      \"invariant_checks\": {},", s.invariant_checks);
            let _ = writeln!(
                out,
                "      \"invariant_violations\": {}",
                s.invariant_violations
            );
            let _ = writeln!(out, "    }}{comma}");
        }
        let _ = writeln!(out, "  ]");
        let _ = writeln!(out, "}}");
        out
    }
}

/// Runs the complete deterministic Raft consensus audit suite across 5 simulated fault scenarios
/// plus a real on-disk `FileRaftStorage` durability and bit-flip rejection check.
pub fn run_raft_consensus_audit(seed: u64) -> io::Result<RaftAuditReport> {
    let mut scenarios = Vec::new();

    // Scenario 1: Initial 5-node election & 25-command KV replication.
    {
        let mut sim = ClusterSim::new(5, RaftConfig::default(), seed)?;
        let leader = sim
            .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)?
            .ok_or_else(|| io::Error::other("scenario 1 failed to elect leader"))?;
        let mut last_idx = 0;
        for i in 0..20u32 {
            last_idx = sim
                .propose_on(
                    leader,
                    KvCommand::Put {
                        key: format!("k:{i:02}").into_bytes(),
                        value: format!("v:{i:02}").into_bytes(),
                    },
                )
                .map_err(io::Error::other)?;
        }
        for i in 0..5u32 {
            last_idx = sim
                .propose_on(
                    leader,
                    KvCommand::Delete {
                        key: format!("k:{i:02}").into_bytes(),
                    },
                )
                .map_err(io::Error::other)?;
        }
        let converged = sim.wait_for_convergence(last_idx, 120)?;
        let keys = sim.node(leader).map_or(0, |n| n.kv_state().len());
        let final_term = sim.node(leader).map_or(0, |n| n.current_term());
        let passed = converged && keys == 15 && sim.oracle.violations.is_empty();
        scenarios.push(ScenarioAudit {
            name: "initial_election_and_replication",
            passed,
            ticks: sim.tick_now(),
            final_term,
            committed_index: last_idx,
            converged_keys: keys,
            messages_sent: sim.messages_sent,
            messages_dropped: sim.messages_dropped,
            invariant_checks: sim.oracle.checks_performed,
            invariant_violations: sim.oracle.violations.len(),
        });
    }

    // Scenario 2: Leader crash, failover election, post-failover writes, old-leader restart catch-up.
    {
        let mut sim = ClusterSim::new(5, RaftConfig::default(), seed.wrapping_add(1))?;
        let leader1 = sim
            .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)?
            .ok_or_else(|| io::Error::other("scenario 2 failed initial election"))?;
        let mut last_idx = 0;
        for i in 0..10u32 {
            last_idx = sim
                .propose_on(
                    leader1,
                    KvCommand::Put {
                        key: format!("phase1:{i}").into_bytes(),
                        value: b"before-crash".to_vec(),
                    },
                )
                .map_err(io::Error::other)?;
        }
        let synced1 = sim.wait_for_convergence(last_idx, 100)?;
        sim.crash_node(leader1);

        let survivors: Vec<NodeId> = (1..=5).filter(|&id| id != leader1).collect();
        let leader2 = sim
            .wait_for_leader_in(&survivors, 120)?
            .ok_or_else(|| io::Error::other("scenario 2 failed failover election"))?;
        for i in 0..10u32 {
            last_idx = sim
                .propose_on(
                    leader2,
                    KvCommand::Put {
                        key: format!("phase2:{i}").into_bytes(),
                        value: b"after-failover".to_vec(),
                    },
                )
                .map_err(io::Error::other)?;
        }
        let applied2 = sim.wait_for_applied(leader2, last_idx, 100)?;
        sim.restart_node(leader1)?;
        let converged = sim.wait_for_convergence(last_idx, 150)?;
        let keys = sim.node(leader1).map_or(0, |n| n.kv_state().len());
        let final_term = sim.node(leader2).map_or(0, |n| n.current_term());
        let passed = synced1
            && applied2
            && converged
            && leader1 != leader2
            && keys == 20
            && sim.oracle.violations.is_empty();
        scenarios.push(ScenarioAudit {
            name: "leader_crash_and_failover",
            passed,
            ticks: sim.tick_now(),
            final_term,
            committed_index: last_idx,
            converged_keys: keys,
            messages_sent: sim.messages_sent,
            messages_dropped: sim.messages_dropped,
            invariant_checks: sim.oracle.checks_performed,
            invariant_violations: sim.oracle.violations.len(),
        });
    }

    // Scenario 3: Minority/majority network partition, uncommitted minority write rollback & heal.
    {
        let mut sim = ClusterSim::new(5, RaftConfig::default(), seed.wrapping_add(2))?;
        let old_leader = sim
            .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)?
            .ok_or_else(|| io::Error::other("scenario 3 failed initial election"))?;
        let base_idx = sim
            .propose_on(
                old_leader,
                KvCommand::Put {
                    key: b"shared".to_vec(),
                    value: b"committed-v1".to_vec(),
                },
            )
            .map_err(io::Error::other)?;
        let synced_base = sim.wait_for_convergence(base_idx, 80)?;

        // Isolate old_leader with 1 follower (minority of 2) vs. remaining 3 nodes (majority).
        let others: Vec<NodeId> = (1..=5).filter(|&id| id != old_leader).collect();
        let minority = [old_leader, others[0]];
        let majority = [others[1], others[2], others[3]];
        sim.partition_groups(&[&minority, &majority]);

        // Propose writes to isolated minority leader — must NOT commit.
        let minority_idx = sim
            .propose_on(
                old_leader,
                KvCommand::Put {
                    key: b"stale-minority".to_vec(),
                    value: b"must-rollback".to_vec(),
                },
            )
            .map_err(io::Error::other)?;

        let new_leader = sim
            .wait_for_leader_in(&majority, 150)?
            .ok_or_else(|| io::Error::other("scenario 3 majority failed to elect leader"))?;
        let majority_idx = sim
            .propose_on(
                new_leader,
                KvCommand::Put {
                    key: b"shared".to_vec(),
                    value: b"majority-v2".to_vec(),
                },
            )
            .map_err(io::Error::other)?;
        let maj_applied = sim.wait_for_applied(new_leader, majority_idx, 100)?;

        let minority_uncommitted = sim
            .node(old_leader)
            .is_some_and(|n| n.commit_index() < minority_idx);

        // Heal partition: old_leader must step down, drop stale entry, and adopt majority-v2.
        sim.heal_all();
        let converged = sim.wait_for_convergence(majority_idx, 150)?;
        let stale_absent = sim
            .node(old_leader)
            .is_some_and(|n| n.get(b"stale-minority").is_none());
        let shared_updated = sim
            .node(old_leader)
            .is_some_and(|n| n.get(b"shared") == Some(b"majority-v2".as_slice()));
        let keys = sim.node(new_leader).map_or(0, |n| n.kv_state().len());
        let final_term = sim.node(new_leader).map_or(0, |n| n.current_term());
        let passed = synced_base
            && maj_applied
            && minority_uncommitted
            && converged
            && stale_absent
            && shared_updated
            && sim.oracle.violations.is_empty();
        scenarios.push(ScenarioAudit {
            name: "minority_majority_partition_and_heal",
            passed,
            ticks: sim.tick_now(),
            final_term,
            committed_index: majority_idx,
            converged_keys: keys,
            messages_sent: sim.messages_sent,
            messages_dropped: sim.messages_dropped,
            invariant_checks: sim.oracle.checks_performed,
            invariant_violations: sim.oracle.violations.len(),
        });
    }

    // Scenario 4: Figure 8 stale-term entry commit safety (no-op disabled on election).
    {
        let cfg = RaftConfig {
            append_noop_on_election: false,
            ..RaftConfig::default()
        };
        let mut sim = ClusterSim::new(5, cfg, seed.wrapping_add(3))?;
        let leader1 = sim
            .wait_for_leader_in(&[1, 2, 3, 4, 5], 100)?
            .ok_or_else(|| io::Error::other("scenario 4 failed initial election"))?;
        let term1 = sim.node(leader1).map_or(0, |n| n.current_term());
        let others: Vec<NodeId> = (1..=5).filter(|&id| id != leader1).collect();
        // Crash 3 followers so leader1 replicates idx1 (term1) to only 1 follower (2/5 total).
        for &id in &others[1..] {
            sim.crash_node(id);
        }
        let idx1 = sim
            .propose_on(
                leader1,
                KvCommand::Put {
                    key: b"fig8".to_vec(),
                    value: b"old-term-val".to_vec(),
                },
            )
            .map_err(io::Error::other)?;
        sim.run_ticks(15)?;
        let uncommitted_in_term1 = sim.node(leader1).is_some_and(|n| n.commit_index() < idx1)
            && sim
                .node(others[0])
                .is_some_and(|n| n.last_log_index() == idx1);

        // Crash leader1 and restart the 3 followers; trigger an election on `others[0]`
        // (which holds old-term idx1) so it wins term2+ and replicates idx1 to a majority.
        sim.crash_node(leader1);
        for &id in &others[1..] {
            sim.restart_node(id)?;
        }
        sim.trigger_election_on(others[0])?;
        let leader2 = sim
            .wait_for_leader_in(&[others[0]], 100)?
            .ok_or_else(|| io::Error::other("scenario 4 failed leader2 election"))?;
        // Replicate old-term entry1 to a majority (4/5 nodes) without proposing a current-term entry.
        sim.run_ticks(25)?;
        let replicated_to_majority = others
            .iter()
            .filter(|&&id| sim.node(id).is_some_and(|n| n.last_log_index() >= idx1))
            .count()
            >= 3;
        let still_uncommitted_fig8 = leader2 == others[0]
            && replicated_to_majority
            && sim
                .node(leader2)
                .is_some_and(|n| n.current_term() > term1 && n.commit_index() < idx1);

        // Now propose a current-term entry: both idx1 and idx2 commit safely together.
        let idx2 = sim
            .propose_on(
                leader2,
                KvCommand::Put {
                    key: b"fig8-anchor".to_vec(),
                    value: b"current-term-val".to_vec(),
                },
            )
            .map_err(io::Error::other)?;
        let committed_after_anchor = sim.wait_for_applied(leader2, idx2, 80)?;
        sim.restart_node(leader1)?;
        let converged = sim.wait_for_convergence(idx2, 120)?;
        let keys = sim.node(leader2).map_or(0, |n| n.kv_state().len());
        let final_term = sim.node(leader2).map_or(0, |n| n.current_term());
        let passed = uncommitted_in_term1
            && still_uncommitted_fig8
            && committed_after_anchor
            && converged
            && keys == 2
            && sim.oracle.violations.is_empty();
        scenarios.push(ScenarioAudit {
            name: "figure8_stale_term_commit_safety",
            passed,
            ticks: sim.tick_now(),
            final_term,
            committed_index: idx2,
            converged_keys: keys,
            messages_sent: sim.messages_sent,
            messages_dropped: sim.messages_dropped,
            invariant_checks: sim.oracle.checks_performed,
            invariant_violations: sim.oracle.violations.len(),
        });
    }

    // Scenario 5: Lossy, duplicating, reordering network chaos + mid-flight leader crash.
    {
        let mut sim = ClusterSim::new(5, RaftConfig::default(), seed.wrapping_add(4))?;
        sim.set_network_faults(NetworkFaultConfig {
            drop_rate_ppm: 150_000,     // 15% drop
            duplicate_rate_ppm: 50_000, // 5% duplicate
            min_delay_ticks: 1,
            max_delay_ticks: 4, // out-of-order delivery
        });
        let mut proposed = 0usize;
        let mut last_idx = 0;
        let mut crashed_once: Option<NodeId> = None;

        for step_round in 0..450u64 {
            sim.step()?;
            if proposed < 30 && step_round % 8 == 0 {
                if let Some(leader) = sim.current_leader() {
                    if let Ok(idx) = sim.propose_on(
                        leader,
                        KvCommand::Put {
                            key: format!("chaos:{proposed:02}").into_bytes(),
                            value: format!("val:{proposed:02}").into_bytes(),
                        },
                    ) {
                        last_idx = idx;
                        proposed += 1;
                    }
                }
            }
            if proposed == 15 && crashed_once.is_none() {
                if let Some(leader) = sim.current_leader() {
                    sim.crash_node(leader);
                    crashed_once = Some(leader);
                }
            }
            if step_round == 260 {
                if let Some(crashed_id) = crashed_once {
                    sim.restart_node(crashed_id)?;
                }
            }
        }
        // Calm the network and verify full cluster convergence with zero invariant violations.
        sim.set_network_faults(NetworkFaultConfig::default());
        let converged = sim.wait_for_convergence(last_idx, 200)?;
        let leader_opt = sim.current_leader();
        let keys = leader_opt
            .and_then(|id| sim.node(id))
            .map_or(0, |n| n.kv_state().len());
        let final_term = leader_opt
            .and_then(|id| sim.node(id))
            .map_or(0, |n| n.current_term());
        let passed = proposed == 30 && converged && keys == 30 && sim.oracle.violations.is_empty();
        scenarios.push(ScenarioAudit {
            name: "lossy_reordering_network_chaos",
            passed,
            ticks: sim.tick_now(),
            final_term,
            committed_index: last_idx,
            converged_keys: keys,
            messages_sent: sim.messages_sent,
            messages_dropped: sim.messages_dropped,
            invariant_checks: sim.oracle.checks_performed,
            invariant_violations: sim.oracle.violations.len(),
        });
    }

    // Scenario 6: Real on-disk FileRaftStorage CRC32 durability & bit-flip rejection check.
    let (disk_persistence_verified, disk_bitflip_rejected) = verify_file_raft_storage(seed)?;

    let total_invariant_checks = scenarios.iter().map(|s| s.invariant_checks).sum();
    let total_invariant_violations: usize = scenarios.iter().map(|s| s.invariant_violations).sum();
    let all_passed = scenarios.iter().all(|s| s.passed)
        && disk_persistence_verified
        && disk_bitflip_rejected
        && total_invariant_violations == 0;

    Ok(RaftAuditReport {
        seed,
        scenarios,
        disk_persistence_verified,
        disk_bitflip_rejected,
        total_invariant_checks,
        total_invariant_violations,
        all_passed,
    })
}

fn verify_file_raft_storage(seed: u64) -> io::Result<(bool, bool)> {
    let dir = std::env::temp_dir().join(format!("kv-raft-audit-{}-{}", std::process::id(), seed));
    fs::create_dir_all(&dir)?;
    let state_path = dir.join("node1.raft");

    let result = (|| -> io::Result<(bool, bool)> {
        let expected = HardState {
            current_term: 7,
            voted_for: Some(3),
            log: vec![
                LogEntry {
                    term: 1,
                    index: 1,
                    command: KvCommand::Noop,
                },
                LogEntry {
                    term: 4,
                    index: 2,
                    command: KvCommand::Put {
                        key: b"course:cs118".to_vec(),
                        value: b"raft-consensus".to_vec(),
                    },
                },
                LogEntry {
                    term: 7,
                    index: 3,
                    command: KvCommand::Delete {
                        key: b"obsolete".to_vec(),
                    },
                },
            ],
        };
        let mut storage = FileRaftStorage::new(&state_path);
        storage.save(&expected)?;
        let reloaded = FileRaftStorage::new(&state_path).load()?;
        let persisted_ok = reloaded == expected;

        // Flip a byte inside the payload and confirm fail-closed InvalidData rejection.
        let mut bytes = fs::read(&state_path)?;
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x01;
        fs::write(&state_path, &bytes)?;
        let bitflip_rejected = matches!(
            FileRaftStorage::new(&state_path).load(),
            Err(err) if err.kind() == io::ErrorKind::InvalidData
        );
        Ok((persisted_ok, bitflip_rejected))
    })();

    let _ = fs::remove_dir_all(&dir);
    result
}

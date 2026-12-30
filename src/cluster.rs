//! Multi-node TCP Raft RPC transport (`DKRR` v1), threaded replicated KV cluster nodes
//! backed by durable on-disk `FileRaftStorage`, Section 8 linearizable `ReadIndex` reads,
//! automatic leader-redirecting client operations, and reproducible YCSB-style replicated
//! cluster benchmarks with Wing-Gong linearizability verification.

use crate::{
    crc32,
    linearizability::{verify_linearizability, ClientOp, ClientResult, HistoryEvent},
    raft::{
        AppendEntriesReq, AppendEntriesResp, DeterministicRng, FileRaftStorage, InstallSnapshotReq,
        InstallSnapshotResp, KvCommand, LogEntry, LogIndex, NodeId, OutboundMessage, RaftConfig,
        RaftError, RaftNode, RequestVoteReq, RequestVoteResp, Role, Rpc, Term,
    },
    MAX_FIELD,
};
use std::{
    collections::BTreeMap,
    fmt, fs,
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc, Barrier, Condvar, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

/// 4-byte magic prefix for framed binary TCP Raft RPC messages (`DKRR` v1).
pub const RAFT_RPC_MAGIC: &[u8; 4] = b"DKRR";
pub const RAFT_RPC_VERSION: u8 = 1;
/// Default maximum allowed Raft RPC payload size (8 MiB, validated pre-allocation).
pub const DEFAULT_MAX_RAFT_RPC_BYTES: usize = 8 * 1024 * 1024;

const RPC_HEADER_LEN: usize = 20;
const RPC_CRC_LEN: usize = 4;

const MSG_REQUEST_VOTE_REQ: u8 = 1;
const MSG_REQUEST_VOTE_RESP: u8 = 2;
const MSG_APPEND_ENTRIES_REQ: u8 = 3;
const MSG_APPEND_ENTRIES_RESP: u8 = 4;
const MSG_INSTALL_SNAPSHOT_REQ: u8 = 5;
const MSG_INSTALL_SNAPSHOT_RESP: u8 = 6;

const CMD_NOOP: u8 = 0;
const CMD_PUT: u8 = 1;
const CMD_DELETE: u8 = 2;

/// Encodes a single `OutboundMessage` into a CRC32-verified `DKRR` v1 binary frame.
pub fn encode_raft_rpc_frame(msg: &OutboundMessage) -> io::Result<Vec<u8>> {
    let mut body = Vec::with_capacity(64);
    let msg_type = match &msg.rpc {
        Rpc::RequestVoteReq(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.extend_from_slice(&r.candidate_id.to_le_bytes());
            body.extend_from_slice(&r.last_log_index.to_le_bytes());
            body.extend_from_slice(&r.last_log_term.to_le_bytes());
            MSG_REQUEST_VOTE_REQ
        }
        Rpc::RequestVoteResp(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.push(u8::from(r.vote_granted));
            MSG_REQUEST_VOTE_RESP
        }
        Rpc::AppendEntriesReq(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.extend_from_slice(&r.leader_id.to_le_bytes());
            body.extend_from_slice(&r.prev_log_index.to_le_bytes());
            body.extend_from_slice(&r.prev_log_term.to_le_bytes());
            body.extend_from_slice(&r.leader_commit.to_le_bytes());
            body.extend_from_slice(&r.heartbeat_seq.to_le_bytes());
            let count = u32::try_from(r.entries.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "too many append entries")
            })?;
            body.extend_from_slice(&count.to_le_bytes());
            for entry in &r.entries {
                body.extend_from_slice(&entry.term.to_le_bytes());
                body.extend_from_slice(&entry.index.to_le_bytes());
                match &entry.command {
                    KvCommand::Noop => {
                        body.push(CMD_NOOP);
                        body.extend_from_slice(&0u32.to_le_bytes());
                        body.extend_from_slice(&0u32.to_le_bytes());
                    }
                    KvCommand::Put { key, value } => {
                        body.push(CMD_PUT);
                        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
                        body.extend_from_slice(&(value.len() as u32).to_le_bytes());
                        body.extend_from_slice(key);
                        body.extend_from_slice(value);
                    }
                    KvCommand::Delete { key } => {
                        body.push(CMD_DELETE);
                        body.extend_from_slice(&(key.len() as u32).to_le_bytes());
                        body.extend_from_slice(&0u32.to_le_bytes());
                        body.extend_from_slice(key);
                    }
                }
            }
            MSG_APPEND_ENTRIES_REQ
        }
        Rpc::AppendEntriesResp(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.push(u8::from(r.success));
            body.extend_from_slice(&r.match_index.to_le_bytes());
            match r.conflict_term {
                Some(ct) => {
                    body.push(1);
                    body.extend_from_slice(&ct.to_le_bytes());
                }
                None => {
                    body.push(0);
                    body.extend_from_slice(&0u64.to_le_bytes());
                }
            }
            body.extend_from_slice(&r.conflict_index.to_le_bytes());
            body.extend_from_slice(&r.heartbeat_seq.to_le_bytes());
            MSG_APPEND_ENTRIES_RESP
        }
        Rpc::InstallSnapshotReq(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.extend_from_slice(&r.leader_id.to_le_bytes());
            body.extend_from_slice(&r.last_included_index.to_le_bytes());
            body.extend_from_slice(&r.last_included_term.to_le_bytes());
            body.extend_from_slice(&r.offset.to_le_bytes());
            body.push(u8::from(r.done));
            let data_len = u32::try_from(r.data.len()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "snapshot chunk exceeds u32")
            })?;
            body.extend_from_slice(&data_len.to_le_bytes());
            body.extend_from_slice(&r.data);
            MSG_INSTALL_SNAPSHOT_REQ
        }
        Rpc::InstallSnapshotResp(r) => {
            body.extend_from_slice(&r.term.to_le_bytes());
            body.push(u8::from(r.accepted));
            body.extend_from_slice(&r.next_offset.to_le_bytes());
            body.extend_from_slice(&r.last_included_index.to_le_bytes());
            MSG_INSTALL_SNAPSHOT_RESP
        }
    };

    let body_len = u32::try_from(body.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "RPC frame exceeds u32::MAX"))?;
    let mut frame = Vec::with_capacity(RPC_HEADER_LEN + body.len() + RPC_CRC_LEN);
    frame.extend_from_slice(RAFT_RPC_MAGIC);
    frame.push(RAFT_RPC_VERSION);
    frame.push(msg_type);
    frame.extend_from_slice(&0u16.to_le_bytes());
    frame.extend_from_slice(&msg.from.to_le_bytes());
    frame.extend_from_slice(&body_len.to_le_bytes());
    frame.extend_from_slice(&body);
    let checksum = crc32(&frame);
    frame.extend_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

/// Reads and CRC32-verifies one `DKRR` v1 frame from `reader`.
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub fn read_raft_rpc_frame<R: Read>(
    reader: &mut R,
    max_body_bytes: usize,
) -> io::Result<Option<(NodeId, Rpc)>> {
    let mut header = [0u8; RPC_HEADER_LEN];
    let mut read_so_far = 0usize;
    while read_so_far < RPC_HEADER_LEN {
        match reader.read(&mut header[read_so_far..]) {
            Ok(0) => {
                if read_so_far == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated DKRR RPC header",
                ));
            }
            Ok(n) => read_so_far += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }

    if &header[0..4] != RAFT_RPC_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid DKRR magic header",
        ));
    }
    if header[4] != RAFT_RPC_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported DKRR version {}", header[4]),
        ));
    }
    let msg_type = header[5];
    let from_node_id = u64::from_le_bytes([
        header[8], header[9], header[10], header[11], header[12], header[13], header[14],
        header[15],
    ]);
    let body_len = u32::from_le_bytes([header[16], header[17], header[18], header[19]]) as usize;
    if body_len > max_body_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("DKRR frame body {body_len} exceeds cap {max_body_bytes}"),
        ));
    }

    let mut body_and_crc = vec![0u8; body_len + RPC_CRC_LEN];
    reader.read_exact(&mut body_and_crc)?;

    let body = &body_and_crc[..body_len];
    let stored_crc = u32::from_le_bytes([
        body_and_crc[body_len],
        body_and_crc[body_len + 1],
        body_and_crc[body_len + 2],
        body_and_crc[body_len + 3],
    ]);
    let mut hasher = crate::Crc32Hasher::new();
    hasher.update(&header);
    hasher.update(body);
    let computed_crc = hasher.finalize();
    if stored_crc != computed_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("DKRR CRC32 mismatch: stored={stored_crc:#x} computed={computed_crc:#x}"),
        ));
    }

    let rpc = decode_rpc_body(msg_type, body)?;
    Ok(Some((from_node_id, rpc)))
}

fn decode_rpc_body(msg_type: u8, body: &[u8]) -> io::Result<Rpc> {
    let mut c = 0usize;
    let rpc = match msg_type {
        MSG_REQUEST_VOTE_REQ => {
            let term = read_u64(body, &mut c)?;
            let candidate_id = read_u64(body, &mut c)?;
            let last_log_index = read_u64(body, &mut c)?;
            let last_log_term = read_u64(body, &mut c)?;
            Rpc::RequestVoteReq(RequestVoteReq {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            })
        }
        MSG_REQUEST_VOTE_RESP => {
            let term = read_u64(body, &mut c)?;
            let vote_granted = read_bool(body, &mut c)?;
            Rpc::RequestVoteResp(RequestVoteResp { term, vote_granted })
        }
        MSG_APPEND_ENTRIES_REQ => {
            let term = read_u64(body, &mut c)?;
            let leader_id = read_u64(body, &mut c)?;
            let prev_log_index = read_u64(body, &mut c)?;
            let prev_log_term = read_u64(body, &mut c)?;
            let leader_commit = read_u64(body, &mut c)?;
            let heartbeat_seq = read_u64(body, &mut c)?;
            let count = read_u32(body, &mut c)? as usize;
            let mut entries = Vec::with_capacity(count.min(256));
            for _ in 0..count {
                let e_term = read_u64(body, &mut c)?;
                let e_index = read_u64(body, &mut c)?;
                let kind = read_u8(body, &mut c)?;
                let key_len = read_u32(body, &mut c)? as usize;
                let val_len = read_u32(body, &mut c)? as usize;
                if key_len > MAX_FIELD || val_len > MAX_FIELD {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "RPC log entry field exceeds MAX_FIELD",
                    ));
                }
                let command = match kind {
                    CMD_NOOP => {
                        if key_len != 0 || val_len != 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "invalid noop lengths",
                            ));
                        }
                        KvCommand::Noop
                    }
                    CMD_PUT => {
                        let key = read_slice(body, &mut c, key_len)?.to_vec();
                        let value = read_slice(body, &mut c, val_len)?.to_vec();
                        KvCommand::Put { key, value }
                    }
                    CMD_DELETE => {
                        if val_len != 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "invalid delete value length",
                            ));
                        }
                        let key = read_slice(body, &mut c, key_len)?.to_vec();
                        KvCommand::Delete { key }
                    }
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "unknown RPC command tag",
                        ));
                    }
                };
                entries.push(LogEntry {
                    term: e_term,
                    index: e_index,
                    command,
                });
            }
            Rpc::AppendEntriesReq(AppendEntriesReq {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                heartbeat_seq,
            })
        }
        MSG_APPEND_ENTRIES_RESP => {
            let term = read_u64(body, &mut c)?;
            let success = read_bool(body, &mut c)?;
            let match_index = read_u64(body, &mut c)?;
            let has_ct = read_bool(body, &mut c)?;
            let ct_raw = read_u64(body, &mut c)?;
            let conflict_term = if has_ct { Some(ct_raw) } else { None };
            let conflict_index = read_u64(body, &mut c)?;
            let heartbeat_seq = read_u64(body, &mut c)?;
            Rpc::AppendEntriesResp(AppendEntriesResp {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                heartbeat_seq,
            })
        }
        MSG_INSTALL_SNAPSHOT_REQ => {
            let term = read_u64(body, &mut c)?;
            let leader_id = read_u64(body, &mut c)?;
            let last_included_index = read_u64(body, &mut c)?;
            let last_included_term = read_u64(body, &mut c)?;
            let offset = read_u64(body, &mut c)?;
            let done = read_bool(body, &mut c)?;
            let data_len = read_u32(body, &mut c)? as usize;
            let data = read_slice(body, &mut c, data_len)?.to_vec();
            Rpc::InstallSnapshotReq(InstallSnapshotReq {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                offset,
                data,
                done,
            })
        }
        MSG_INSTALL_SNAPSHOT_RESP => {
            let term = read_u64(body, &mut c)?;
            let accepted = read_bool(body, &mut c)?;
            let next_offset = read_u64(body, &mut c)?;
            let last_included_index = read_u64(body, &mut c)?;
            Rpc::InstallSnapshotResp(InstallSnapshotResp {
                term,
                accepted,
                next_offset,
                last_included_index,
            })
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown DKRR message type {msg_type}"),
            ));
        }
    };
    if c != body.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in DKRR RPC body",
        ));
    }
    Ok(rpc)
}

fn read_u8(buf: &[u8], c: &mut usize) -> io::Result<u8> {
    if *c >= buf.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "EOF reading u8"));
    }
    let v = buf[*c];
    *c += 1;
    Ok(v)
}

fn read_bool(buf: &[u8], c: &mut usize) -> io::Result<bool> {
    match read_u8(buf, c)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid boolean byte",
        )),
    }
}

fn read_u32(buf: &[u8], c: &mut usize) -> io::Result<u32> {
    let s = read_slice(buf, c, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(buf: &[u8], c: &mut usize) -> io::Result<u64> {
    let s = read_slice(buf, c, 8)?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

fn read_slice<'a>(buf: &'a [u8], c: &mut usize, len: usize) -> io::Result<&'a [u8]> {
    let end = c
        .checked_add(len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "slice overflow"))?;
    if end > buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected EOF in DKRR payload",
        ));
    }
    let s = &buf[*c..end];
    *c = end;
    Ok(s)
}

/// Errors returned by replicated TCP cluster operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterError {
    NotLeader { leader_hint: Option<NodeId> },
    Timeout(String),
    InvalidCommand(String),
    Storage(String),
    Shutdown,
}

impl fmt::Display for ClusterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClusterError::NotLeader { leader_hint } => {
                write!(f, "not leader (leader_hint={leader_hint:?})")
            }
            ClusterError::Timeout(msg) => write!(f, "cluster operation timed out: {msg}"),
            ClusterError::InvalidCommand(msg) => write!(f, "invalid command: {msg}"),
            ClusterError::Storage(msg) => write!(f, "storage error: {msg}"),
            ClusterError::Shutdown => write!(f, "cluster node is shutting down"),
        }
    }
}

impl std::error::Error for ClusterError {}

/// Runtime configuration for a `ReplicatedKvNode`.
#[derive(Debug, Clone)]
pub struct ClusterNodeConfig {
    pub tick_interval: Duration,
    pub rpc_timeout: Duration,
    pub max_rpc_bytes: usize,
    pub raft_config: RaftConfig,
}

impl Default for ClusterNodeConfig {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(12),
            rpc_timeout: Duration::from_millis(150),
            max_rpc_bytes: DEFAULT_MAX_RAFT_RPC_BYTES,
            raft_config: RaftConfig::default(),
        }
    }
}

/// Point-in-time status snapshot for a live `ReplicatedKvNode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub id: NodeId,
    pub addr: SocketAddr,
    pub role: Role,
    pub term: Term,
    pub leader_id: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub snapshot_index: LogIndex,
    pub log_len: usize,
    pub kv_len: usize,
    pub snapshots_taken: u64,
    pub snapshots_installed: u64,
    pub rpcs_sent: u64,
    pub rpcs_received: u64,
}

struct PendingWrite {
    term: Term,
    tx: mpsc::Sender<Result<LogIndex, ClusterError>>,
}

struct PendingRead {
    key: Vec<u8>,
    tx: mpsc::Sender<Result<Option<Vec<u8>>, ClusterError>>,
}

struct NodeRuntime {
    raft: RaftNode<FileRaftStorage>,
    pending_writes: BTreeMap<LogIndex, PendingWrite>,
    pending_reads: BTreeMap<u64, PendingRead>,
    rpcs_sent: u64,
    rpcs_received: u64,
}

impl NodeRuntime {
    fn resolve_pending(&mut self) {
        let role = self.raft.role();
        let cur_term = self.raft.current_term();
        let leader_hint = self.raft.leader_id();
        let last_applied = self.raft.last_applied();

        if role != Role::Leader {
            let writes = std::mem::take(&mut self.pending_writes);
            for (_, pw) in writes {
                let _ = pw.tx.send(Err(ClusterError::NotLeader { leader_hint }));
            }
        } else {
            let ready_indices: Vec<LogIndex> = self
                .pending_writes
                .iter()
                .filter(|(&idx, pw)| idx <= last_applied || pw.term != cur_term)
                .map(|(&idx, _)| idx)
                .collect();
            for idx in ready_indices {
                if let Some(pw) = self.pending_writes.remove(&idx) {
                    if pw.term == cur_term && idx <= last_applied {
                        let _ = pw.tx.send(Ok(idx));
                    } else {
                        let _ = pw.tx.send(Err(ClusterError::NotLeader { leader_hint }));
                    }
                }
            }
        }

        for aborted_seq in self.raft.take_aborted_reads() {
            if let Some(pr) = self.pending_reads.remove(&aborted_seq) {
                let _ = pr.tx.send(Err(ClusterError::NotLeader { leader_hint }));
            }
        }

        for confirmed in self.raft.take_confirmed_reads() {
            if let Some(pr) = self.pending_reads.remove(&confirmed.read_seq) {
                let val = self.raft.get(&pr.key).map(|b| b.to_vec());
                let _ = pr.tx.send(Ok(val));
            }
        }
    }

    fn abort_all_on_shutdown(&mut self) {
        let writes = std::mem::take(&mut self.pending_writes);
        for (_, pw) in writes {
            let _ = pw.tx.send(Err(ClusterError::Shutdown));
        }
        let reads = std::mem::take(&mut self.pending_reads);
        for (_, pr) in reads {
            let _ = pr.tx.send(Err(ClusterError::Shutdown));
        }
    }
}

type PeerSenders = Mutex<Option<BTreeMap<NodeId, mpsc::SyncSender<OutboundMessage>>>>;

fn dispatch_messages(peer_txs: &PeerSenders, messages: Vec<OutboundMessage>) {
    if messages.is_empty() {
        return;
    }
    let guard = peer_txs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(map) = guard.as_ref() {
        for msg in messages {
            if let Some(tx) = map.get(&msg.to) {
                // Non-blocking try_send ensures a slow or crashed peer never stalls the leader.
                let _ = tx.try_send(msg);
            }
        }
    }
}

/// Real threaded TCP Raft consensus node backed by on-disk `FileRaftStorage`.
pub struct ReplicatedKvNode {
    id: NodeId,
    addr: SocketAddr,
    runtime: Arc<Mutex<NodeRuntime>>,
    peer_txs: Arc<PeerSenders>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<(Mutex<bool>, Condvar)>,
    inbound_streams: Arc<Mutex<Vec<TcpStream>>>,
    inbound_handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept_thread: Option<JoinHandle<()>>,
    tick_thread: Option<JoinHandle<()>>,
    sender_threads: Vec<JoinHandle<()>>,
}

impl ReplicatedKvNode {
    /// Starts a `ReplicatedKvNode` bound to a pre-bound `TcpListener` so multi-node clusters
    /// can allocate ephemeral ports with zero TOCTOU port collisions.
    pub fn start_with_listener(
        id: NodeId,
        listener: TcpListener,
        all_peers: &BTreeMap<NodeId, SocketAddr>,
        storage_path: impl AsRef<Path>,
        config: ClusterNodeConfig,
        rng_seed: u64,
    ) -> io::Result<Self> {
        let addr = listener.local_addr()?;
        let all_ids: Vec<NodeId> = all_peers.keys().copied().collect();
        let storage = FileRaftStorage::new(storage_path);
        let raft = RaftNode::new(id, &all_ids, config.raft_config.clone(), storage, rng_seed)?;

        let runtime = Arc::new(Mutex::new(NodeRuntime {
            raft,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            rpcs_sent: 0,
            rpcs_received: 0,
        }));
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_notify = Arc::new((Mutex::new(false), Condvar::new()));
        let inbound_streams: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        let inbound_handles: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));

        // Spawn one persistent outbound TCP sender thread per peer.
        let mut tx_map = BTreeMap::new();
        let mut sender_threads = Vec::new();
        for (&peer_id, &peer_addr) in all_peers {
            if peer_id == id {
                continue;
            }
            let (tx, rx) = mpsc::sync_channel::<OutboundMessage>(128);
            tx_map.insert(peer_id, tx);
            let rpc_timeout = config.rpc_timeout;
            let stop_flag = Arc::clone(&shutdown);
            let handle = thread::Builder::new()
                .name(format!("raft-{id}-tx-{peer_id}"))
                .spawn(move || {
                    run_peer_sender_loop(peer_addr, rx, rpc_timeout, stop_flag);
                })?;
            sender_threads.push(handle);
        }
        let peer_txs = Arc::new(Mutex::new(Some(tx_map)));

        // Spawn TCP accept loop for inbound DKRR v1 peer RPC frames.
        let accept_runtime = Arc::clone(&runtime);
        let accept_peer_txs = Arc::clone(&peer_txs);
        let accept_shutdown = Arc::clone(&shutdown);
        let accept_streams = Arc::clone(&inbound_streams);
        let accept_handles = Arc::clone(&inbound_handles);
        let max_rpc_bytes = config.max_rpc_bytes;
        let accept_thread = thread::Builder::new()
            .name(format!("raft-{id}-accept"))
            .spawn(move || {
                for incoming in listener.incoming() {
                    if accept_shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(stream) = incoming else {
                        if accept_shutdown.load(Ordering::Acquire) {
                            break;
                        }
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    if let Ok(cloned) = stream.try_clone() {
                        accept_streams
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(cloned);
                    }
                    let rt = Arc::clone(&accept_runtime);
                    let txs = Arc::clone(&accept_peer_txs);
                    let stop = Arc::clone(&accept_shutdown);
                    if let Ok(h) =
                        thread::Builder::new()
                            .name(format!("raft-{id}-rx"))
                            .spawn(move || {
                                run_inbound_conn_loop(stream, rt, txs, stop, max_rpc_bytes);
                            })
                    {
                        accept_handles
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(h);
                    }
                }
            })?;

        // Spawn Raft logical tick thread (instant wakeup on shutdown via Condvar).
        let tick_runtime = Arc::clone(&runtime);
        let tick_peer_txs = Arc::clone(&peer_txs);
        let tick_shutdown = Arc::clone(&shutdown);
        let tick_notify = Arc::clone(&shutdown_notify);
        let tick_interval = config.tick_interval;
        let tick_thread = thread::Builder::new()
            .name(format!("raft-{id}-tick"))
            .spawn(move || {
                let (lock, cv) = &*tick_notify;
                loop {
                    {
                        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                        if *guard || tick_shutdown.load(Ordering::Acquire) {
                            break;
                        }
                        let (guard, _) = cv
                            .wait_timeout(guard, tick_interval)
                            .unwrap_or_else(|e| e.into_inner());
                        if *guard || tick_shutdown.load(Ordering::Acquire) {
                            break;
                        }
                    }
                    let outbound = {
                        let mut rt = tick_runtime.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = rt.raft.tick();
                        rt.resolve_pending();
                        let msgs = rt.raft.drain_outbox();
                        rt.rpcs_sent += msgs.len() as u64;
                        msgs
                    };
                    dispatch_messages(&tick_peer_txs, outbound);
                }
            })?;

        Ok(Self {
            id,
            addr,
            runtime,
            peer_txs,
            shutdown,
            shutdown_notify,
            inbound_streams,
            inbound_handles,
            accept_thread: Some(accept_thread),
            tick_thread: Some(tick_thread),
            sender_threads,
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn status(&self) -> NodeStatus {
        let rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        NodeStatus {
            id: self.id,
            addr: self.addr,
            role: rt.raft.role(),
            term: rt.raft.current_term(),
            leader_id: rt.raft.leader_id(),
            commit_index: rt.raft.commit_index(),
            last_applied: rt.raft.last_applied(),
            snapshot_index: rt.raft.snapshot_index(),
            log_len: rt.raft.log().len(),
            kv_len: rt.raft.kv_state().len(),
            snapshots_taken: rt.raft.snapshots_taken(),
            snapshots_installed: rt.raft.snapshots_installed(),
            rpcs_sent: rt.rpcs_sent,
            rpcs_received: rt.rpcs_received,
        }
    }

    /// Replicates a `Put` through Raft consensus and waits until quorum-committed and applied.
    pub fn put(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        timeout: Duration,
    ) -> Result<LogIndex, ClusterError> {
        self.propose_and_wait(KvCommand::Put { key, value }, timeout)
    }

    /// Replicates a `Delete` through Raft consensus and waits until quorum-committed and applied.
    pub fn delete(&self, key: Vec<u8>, timeout: Duration) -> Result<LogIndex, ClusterError> {
        self.propose_and_wait(KvCommand::Delete { key }, timeout)
    }

    fn propose_and_wait(
        &self,
        cmd: KvCommand,
        timeout: Duration,
    ) -> Result<LogIndex, ClusterError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(ClusterError::Shutdown);
        }
        let (tx, rx) = mpsc::channel();
        let (idx, outbound) = {
            let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
            let idx = rt.raft.propose(cmd).map_err(|e| match e {
                RaftError::NotLeader { leader_hint } => ClusterError::NotLeader { leader_hint },
                RaftError::InvalidCommand(msg) => ClusterError::InvalidCommand(msg),
                RaftError::Storage(msg) => ClusterError::Storage(msg),
            })?;
            let term = rt.raft.current_term();
            rt.pending_writes.insert(idx, PendingWrite { term, tx });
            rt.resolve_pending();
            let msgs = rt.raft.drain_outbox();
            rt.rpcs_sent += msgs.len() as u64;
            (idx, msgs)
        };
        dispatch_messages(&self.peer_txs, outbound);

        match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
                rt.pending_writes.remove(&idx);
                Err(ClusterError::Timeout(format!(
                    "write index {idx} timed out after {timeout:?}"
                )))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(ClusterError::Shutdown),
        }
    }

    /// Executes a strictly linearizable read via Raft Section 8 `ReadIndex` quorum heartbeat
    /// confirmation before reading the local applied KV state machine.
    pub fn get_linearizable(
        &self,
        key: &[u8],
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, ClusterError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(ClusterError::Shutdown);
        }
        let (tx, rx) = mpsc::channel();
        let (seq, outbound) = {
            let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
            let seq = rt.raft.request_read_index().map_err(|e| match e {
                RaftError::NotLeader { leader_hint } => ClusterError::NotLeader { leader_hint },
                RaftError::InvalidCommand(msg) => ClusterError::InvalidCommand(msg),
                RaftError::Storage(msg) => ClusterError::Storage(msg),
            })?;
            rt.pending_reads.insert(
                seq,
                PendingRead {
                    key: key.to_vec(),
                    tx,
                },
            );
            rt.resolve_pending();
            let msgs = rt.raft.drain_outbox();
            rt.rpcs_sent += msgs.len() as u64;
            (seq, msgs)
        };
        dispatch_messages(&self.peer_txs, outbound);

        match rx.recv_timeout(timeout) {
            Ok(res) => res,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
                rt.pending_reads.remove(&seq);
                Err(ClusterError::Timeout(format!(
                    "linearizable read seq {seq} timed out after {timeout:?}"
                )))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(ClusterError::Shutdown),
        }
    }

    /// Reads the node's local applied KV state without quorum confirmation (may be stale).
    pub fn get_local_stale(&self, key: &[u8]) -> Option<Vec<u8>> {
        let rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        rt.raft.get(key).map(|b| b.to_vec())
    }

    /// Triggers immediate snapshot compaction of applied log entries on this node.
    pub fn compact_snapshot(&self) -> io::Result<bool> {
        let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        rt.raft.compact_snapshot()
    }

    /// Deterministically shuts down all background threads, sockets, and pending requests.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::Release);
        {
            let (lock, cv) = &*self.shutdown_notify;
            let mut flag = lock.lock().unwrap_or_else(|e| e.into_inner());
            *flag = true;
            cv.notify_all();
        }
        {
            let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
            rt.abort_all_on_shutdown();
        }
        if let Some(h) = self.tick_thread.take() {
            let _ = h.join();
        }
        // Wake blocking accept() loop.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(50));
        if let Some(h) = self.accept_thread.take() {
            let _ = h.join();
        }
        {
            let streams = self
                .inbound_streams
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for s in streams.iter() {
                let _ = s.shutdown(Shutdown::Both);
            }
        }
        {
            let mut handles = self
                .inbound_handles
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for h in handles.drain(..) {
                let _ = h.join();
            }
        }
        // Close all outbound peer channels so sender threads exit immediately.
        {
            let mut guard = self.peer_txs.lock().unwrap_or_else(|e| e.into_inner());
            guard.take();
        }
        for h in self.sender_threads.drain(..) {
            let _ = h.join();
        }
    }
}

fn run_peer_sender_loop(
    peer_addr: SocketAddr,
    rx: mpsc::Receiver<OutboundMessage>,
    rpc_timeout: Duration,
    shutdown: Arc<AtomicBool>,
) {
    let mut conn: Option<TcpStream> = None;
    while let Ok(msg) = rx.recv() {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        let Ok(frame) = encode_raft_rpc_frame(&msg) else {
            continue;
        };
        if conn.is_none() {
            if let Ok(stream) = TcpStream::connect_timeout(&peer_addr, rpc_timeout) {
                let _ = stream.set_nodelay(true);
                let _ = stream.set_write_timeout(Some(rpc_timeout));
                conn = Some(stream);
            }
        }
        if let Some(stream) = conn.as_mut() {
            if stream.write_all(&frame).is_err() {
                conn = None;
                // Retry once on a fresh TCP connection in case the peer just restarted.
                if !shutdown.load(Ordering::Acquire) {
                    if let Ok(mut fresh) = TcpStream::connect_timeout(&peer_addr, rpc_timeout) {
                        let _ = fresh.set_nodelay(true);
                        let _ = fresh.set_write_timeout(Some(rpc_timeout));
                        if fresh.write_all(&frame).is_ok() {
                            conn = Some(fresh);
                        }
                    }
                }
            }
        }
    }
}

fn run_inbound_conn_loop(
    mut stream: TcpStream,
    runtime: Arc<Mutex<NodeRuntime>>,
    peer_txs: Arc<PeerSenders>,
    shutdown: Arc<AtomicBool>,
    max_rpc_bytes: usize,
) {
    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        match read_raft_rpc_frame(&mut stream, max_rpc_bytes) {
            Ok(Some((from, rpc))) => {
                let outbound = {
                    let mut rt = runtime.lock().unwrap_or_else(|e| e.into_inner());
                    rt.rpcs_received += 1;
                    let _ = rt.raft.handle_rpc(from, rpc);
                    rt.resolve_pending();
                    let msgs = rt.raft.drain_outbox();
                    rt.rpcs_sent += msgs.len() as u64;
                    msgs
                };
                dispatch_messages(&peer_txs, outbound);
            }
            Ok(None) | Err(_) => break,
        }
    }
}

/// Manages a live local multi-node TCP Raft cluster for integration tests, crash/restart
/// failover testing, linearizability verification, and YCSB-style benchmarks.
pub struct LocalTcpCluster {
    data_dir: PathBuf,
    peers: BTreeMap<NodeId, SocketAddr>,
    config: ClusterNodeConfig,
    seed: u64,
    nodes: BTreeMap<NodeId, ReplicatedKvNode>,
}

impl LocalTcpCluster {
    pub fn start(
        node_count: u64,
        data_dir: impl AsRef<Path>,
        config: ClusterNodeConfig,
        seed: u64,
    ) -> io::Result<Self> {
        let dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let mut listeners = Vec::with_capacity(node_count as usize);
        let mut peers = BTreeMap::new();
        for id in 1..=node_count {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let addr = listener.local_addr()?;
            peers.insert(id, addr);
            listeners.push((id, listener));
        }

        let mut nodes = BTreeMap::new();
        for (id, listener) in listeners {
            let storage_path = dir.join(format!("node_{id}.raft"));
            let node = ReplicatedKvNode::start_with_listener(
                id,
                listener,
                &peers,
                storage_path,
                config.clone(),
                seed,
            )?;
            nodes.insert(id, node);
        }

        Ok(Self {
            data_dir: dir,
            peers,
            config,
            seed,
            nodes,
        })
    }

    pub fn node(&self, id: NodeId) -> Option<&ReplicatedKvNode> {
        self.nodes.get(&id)
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        self.peers.keys().copied().collect()
    }

    pub fn live_node_ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    pub fn storage_path(&self, id: NodeId) -> PathBuf {
        self.data_dir.join(format!("node_{id}.raft"))
    }

    /// Finds the current leader with the highest term, if one exists.
    pub fn current_leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .map(|n| n.status())
            .filter(|s| s.role == Role::Leader)
            .max_by_key(|s| s.term)
            .map(|s| s.id)
    }

    /// Waits until a leader is elected (and optionally commits its initial election no-op).
    pub fn wait_for_leader(&self, timeout: Duration) -> Option<NodeId> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(id) = self.current_leader() {
                if let Some(node) = self.nodes.get(&id) {
                    let st = node.status();
                    if st.commit_index >= 1 || !self.config.raft_config.append_noop_on_election {
                        return Some(id);
                    }
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    }

    /// Waits until all currently live nodes have `last_applied >= min_index`.
    pub fn wait_for_all_applied(&self, min_index: LogIndex, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let ok = self
                .nodes
                .values()
                .all(|n| n.status().last_applied >= min_index);
            if ok {
                return true;
            }
            thread::sleep(Duration::from_millis(10));
        }
        false
    }

    /// Simulates a node crash/stop while keeping its persisted `FileRaftStorage` intact on disk.
    pub fn stop_node(&mut self, id: NodeId) -> bool {
        if let Some(node) = self.nodes.remove(&id) {
            node.shutdown();
            true
        } else {
            false
        }
    }

    /// Restarts a previously stopped node from its persisted `FileRaftStorage` on its original port.
    pub fn restart_node(&mut self, id: NodeId) -> io::Result<()> {
        let Some(&addr) = self.peers.get(&id) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown node id {id}"),
            ));
        };
        let mut listener_opt = None;
        for _ in 0..30 {
            match TcpListener::bind(addr) {
                Ok(l) => {
                    listener_opt = Some(l);
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                    thread::sleep(Duration::from_millis(15));
                }
                Err(e) => return Err(e),
            }
        }
        let listener = listener_opt.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("failed to rebind {addr} for node {id}"),
            )
        })?;
        let storage_path = self.storage_path(id);
        let node = ReplicatedKvNode::start_with_listener(
            id,
            listener,
            &self.peers,
            storage_path,
            self.config.clone(),
            self.seed ^ id.wrapping_mul(0xBEEF),
        )?;
        self.nodes.insert(id, node);
        Ok(())
    }

    /// Submits a replicated `Put`, following `NotLeader` redirects until `timeout`.
    pub fn put(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        timeout: Duration,
    ) -> Result<LogIndex, ClusterError> {
        let deadline = Instant::now() + timeout;
        let mut target = self.current_leader();
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(ClusterError::Timeout("cluster put timed out".to_string()));
            }
            let remaining = (deadline - now).min(Duration::from_millis(500));
            let node_id = target
                .or_else(|| self.current_leader())
                .or_else(|| self.nodes.keys().next().copied());
            let Some(id) = node_id else {
                return Err(ClusterError::Shutdown);
            };
            if let Some(node) = self.nodes.get(&id) {
                match node.put(key.clone(), value.clone(), remaining) {
                    Ok(idx) => return Ok(idx),
                    Err(ClusterError::NotLeader { leader_hint }) => {
                        target = leader_hint.filter(|&h| h != id);
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(ClusterError::Timeout(_)) => {
                        target = None;
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) => return Err(e),
                }
            } else {
                target = None;
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// Submits a replicated `Delete`, following `NotLeader` redirects until `timeout`.
    pub fn delete(&self, key: Vec<u8>, timeout: Duration) -> Result<LogIndex, ClusterError> {
        let deadline = Instant::now() + timeout;
        let mut target = self.current_leader();
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(ClusterError::Timeout(
                    "cluster delete timed out".to_string(),
                ));
            }
            let remaining = (deadline - now).min(Duration::from_millis(500));
            let node_id = target
                .or_else(|| self.current_leader())
                .or_else(|| self.nodes.keys().next().copied());
            let Some(id) = node_id else {
                return Err(ClusterError::Shutdown);
            };
            if let Some(node) = self.nodes.get(&id) {
                match node.delete(key.clone(), remaining) {
                    Ok(idx) => return Ok(idx),
                    Err(ClusterError::NotLeader { leader_hint }) => {
                        target = leader_hint.filter(|&h| h != id);
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(ClusterError::Timeout(_)) => {
                        target = None;
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) => return Err(e),
                }
            } else {
                target = None;
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// Executes a linearizable `ReadIndex` `Get`, following `NotLeader` redirects until `timeout`.
    pub fn get_linearizable(
        &self,
        key: &[u8],
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, ClusterError> {
        let deadline = Instant::now() + timeout;
        let mut target = self.current_leader();
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(ClusterError::Timeout(
                    "cluster linearizable get timed out".to_string(),
                ));
            }
            let remaining = (deadline - now).min(Duration::from_millis(500));
            let node_id = target
                .or_else(|| self.current_leader())
                .or_else(|| self.nodes.keys().next().copied());
            let Some(id) = node_id else {
                return Err(ClusterError::Shutdown);
            };
            if let Some(node) = self.nodes.get(&id) {
                match node.get_linearizable(key, remaining) {
                    Ok(val) => return Ok(val),
                    Err(ClusterError::NotLeader { leader_hint }) => {
                        target = leader_hint.filter(|&h| h != id);
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(ClusterError::Timeout(_)) => {
                        target = None;
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) => return Err(e),
                }
            } else {
                target = None;
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    pub fn shutdown_all(mut self) {
        let nodes = std::mem::take(&mut self.nodes);
        for (_, node) in nodes {
            node.shutdown();
        }
    }
}

/// Metrics for one YCSB-style replicated workload phase.
#[derive(Debug, Clone)]
pub struct YcsbWorkloadMetrics {
    pub name: &'static str,
    pub read_ratio_pct: u32,
    pub ops: usize,
    pub reads: usize,
    pub writes: usize,
    pub wall_seconds: f64,
    pub ops_per_sec: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
}

/// Summary of the real TCP `InstallSnapshot` catch-up verification step.
#[derive(Debug, Clone)]
pub struct TcpSnapshotCatchupMetrics {
    pub leader_snapshot_index: LogIndex,
    pub follower_snapshots_installed: u64,
    pub catchup_ms: f64,
    pub converged_keys: usize,
    pub passed: bool,
}

/// Reproducible YCSB-style 3-node TCP Raft cluster benchmark + linearizability report.
#[derive(Debug, Clone)]
pub struct ClusterYcsbReport {
    pub cluster_nodes: u64,
    pub clients: usize,
    pub key_space: usize,
    pub value_bytes: usize,
    pub workloads: Vec<YcsbWorkloadMetrics>,
    pub linearizability_verified: bool,
    pub linearizability_ops_checked: usize,
    pub linearizability_keys_checked: usize,
    pub linearizability_max_component: usize,
    pub snapshot_catchup: TcpSnapshotCatchupMetrics,
    pub all_passed: bool,
}

impl ClusterYcsbReport {
    pub fn to_json(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(2048);
        let _ = writeln!(out, "{{");
        let _ = writeln!(
            out,
            "  \"benchmark\": \"distributed-kv-store-3node-tcp-raft-ycsb\","
        );
        let _ = writeln!(out, "  \"protocol\": \"DKRR_v1_framed_tcp_raft\",");
        let _ = writeln!(
            out,
            "  \"durability\": \"quorum_fsync_per_hard_state_dkvr_v2\","
        );
        let _ = writeln!(
            out,
            "  \"read_consistency\": \"raft_section8_read_index_linearizable\","
        );
        let _ = writeln!(out, "  \"cluster_nodes\": {},", self.cluster_nodes);
        let _ = writeln!(out, "  \"clients\": {},", self.clients);
        let _ = writeln!(out, "  \"key_space\": {},", self.key_space);
        let _ = writeln!(out, "  \"value_bytes\": {},", self.value_bytes);
        let _ = writeln!(out, "  \"linearizability\": {{");
        let _ = writeln!(out, "    \"verified\": {},", self.linearizability_verified);
        let _ = writeln!(
            out,
            "    \"ops_checked\": {},",
            self.linearizability_ops_checked
        );
        let _ = writeln!(
            out,
            "    \"keys_checked\": {},",
            self.linearizability_keys_checked
        );
        let _ = writeln!(
            out,
            "    \"max_concurrent_component\": {}",
            self.linearizability_max_component
        );
        let _ = writeln!(out, "  }},");
        let _ = writeln!(out, "  \"tcp_install_snapshot_catchup\": {{");
        let _ = writeln!(
            out,
            "    \"leader_snapshot_index\": {},",
            self.snapshot_catchup.leader_snapshot_index
        );
        let _ = writeln!(
            out,
            "    \"follower_snapshots_installed\": {},",
            self.snapshot_catchup.follower_snapshots_installed
        );
        let _ = writeln!(
            out,
            "    \"catchup_ms\": {:.3},",
            self.snapshot_catchup.catchup_ms
        );
        let _ = writeln!(
            out,
            "    \"converged_keys\": {},",
            self.snapshot_catchup.converged_keys
        );
        let _ = writeln!(out, "    \"passed\": {}", self.snapshot_catchup.passed);
        let _ = writeln!(out, "  }},");
        let _ = writeln!(out, "  \"workloads\": [");
        for (i, w) in self.workloads.iter().enumerate() {
            let comma = if i + 1 == self.workloads.len() {
                ""
            } else {
                ","
            };
            let _ = writeln!(out, "    {{");
            let _ = writeln!(out, "      \"name\": \"{}\",", w.name);
            let _ = writeln!(out, "      \"read_ratio_pct\": {},", w.read_ratio_pct);
            let _ = writeln!(out, "      \"ops\": {},", w.ops);
            let _ = writeln!(out, "      \"reads\": {},", w.reads);
            let _ = writeln!(out, "      \"writes\": {},", w.writes);
            let _ = writeln!(out, "      \"wall_seconds\": {:.6},", w.wall_seconds);
            let _ = writeln!(out, "      \"ops_per_sec\": {:.2},", w.ops_per_sec);
            let _ = writeln!(out, "      \"p50_us\": {:.2},", w.p50_us);
            let _ = writeln!(out, "      \"p95_us\": {:.2},", w.p95_us);
            let _ = writeln!(out, "      \"p99_us\": {:.2}", w.p99_us);
            let _ = writeln!(out, "    }}{comma}");
        }
        let _ = writeln!(out, "  ],");
        let _ = writeln!(out, "  \"all_passed\": {},", self.all_passed);
        let _ = writeln!(
            out,
            "  \"scope\": \"3-node loopback TCP Raft cluster with full DKVR v2 atomic fsync persistence and Section 8 ReadIndex linearizable reads; local loopback latency, not WAN production capacity\""
        );
        let _ = writeln!(out, "}}");
        out
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Runs a reproducible YCSB-style benchmark (Workloads A/B/C) + exact Wing-Gong linearizability
/// verification + real TCP `InstallSnapshot` catch-up audit against a 3-node loopback Raft cluster.
pub fn run_cluster_ycsb_benchmark(
    ops_per_workload: usize,
    clients: usize,
    seed: u64,
) -> io::Result<ClusterYcsbReport> {
    let clients = clients.max(1);
    let key_space = 32usize;
    let value_bytes = 128usize;
    let dir = std::env::temp_dir().join(format!("kv-cluster-ycsb-{}-{seed}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);

    let result = (|| -> io::Result<ClusterYcsbReport> {
        let cfg = ClusterNodeConfig {
            tick_interval: Duration::from_millis(12),
            rpc_timeout: Duration::from_millis(200),
            max_rpc_bytes: DEFAULT_MAX_RAFT_RPC_BYTES,
            raft_config: RaftConfig {
                election_timeout_min_ticks: 10,
                election_timeout_max_ticks: 22,
                heartbeat_interval_ticks: 3,
                max_entries_per_append: 64,
                append_noop_on_election: true,
                snapshot_chunk_bytes: 512,
                snapshot_threshold_entries: Some(128),
            },
        };
        let mut cluster = LocalTcpCluster::start(3, &dir, cfg, seed)?;
        cluster
            .wait_for_leader(Duration::from_secs(5))
            .ok_or_else(|| io::Error::other("3-node TCP cluster failed to elect leader"))?;

        let epoch = Instant::now();
        let next_op_id = Arc::new(AtomicUsize::new(1));
        let history: Arc<Mutex<Vec<HistoryEvent>>> = Arc::new(Mutex::new(Vec::new()));

        // Seed initial key space and record every seed write in the linearizability history.
        let seed_val = vec![b's'; value_bytes];
        for k in 0..key_space {
            let key = format!("ycsb:{k:04}").into_bytes();
            let invoke_ns = epoch.elapsed().as_nanos() as u64;
            cluster
                .put(key.clone(), seed_val.clone(), Duration::from_secs(5))
                .map_err(io::Error::other)?;
            let complete_ns = epoch.elapsed().as_nanos() as u64;
            let op_id = next_op_id.fetch_add(1, Ordering::Relaxed);
            history
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(HistoryEvent {
                    op_id,
                    client_id: 0,
                    invoke_ns,
                    complete_ns,
                    op: ClientOp::Put {
                        key,
                        value: seed_val.clone(),
                    },
                    result: ClientResult::Ok,
                });
        }

        let workload_specs: [(&'static str, u32); 3] = [
            ("YCSB_A_update_heavy_50R_50W", 50),
            ("YCSB_B_read_mostly_95R_5W", 95),
            ("YCSB_C_read_only_100R_ReadIndex", 100),
        ];

        let mut workloads = Vec::with_capacity(workload_specs.len());
        let ops_per_client = (ops_per_workload / clients).max(1);

        // Execute workloads concurrently using scoped threads sharing `&cluster`.
        for (w_idx, &(w_name, read_ratio_pct)) in workload_specs.iter().enumerate() {
            let barrier = Arc::new(Barrier::new(clients));
            let w_start = Instant::now();
            let mut all_lats = Vec::with_capacity(ops_per_client * clients);
            let mut total_reads = 0usize;
            let mut total_writes = 0usize;

            let cluster_ref = &cluster;
            let thread_results: Vec<io::Result<(Vec<f64>, usize, usize)>> =
                thread::scope(|scope| {
                    let mut handles = Vec::with_capacity(clients);
                    for cid in 0..clients {
                        let b = Arc::clone(&barrier);
                        let hist = Arc::clone(&history);
                        let op_counter = Arc::clone(&next_op_id);
                        handles.push(scope.spawn(move || {
                            let mut rng = DeterministicRng::new(
                                seed ^ ((w_idx as u64 + 1) << 32) ^ (cid as u64 + 17),
                            );
                            let mut lats = Vec::with_capacity(ops_per_client);
                            let mut reads = 0usize;
                            let mut writes = 0usize;
                            b.wait();
                            for step in 0..ops_per_client {
                                // Skewed hot-key selection (quadratic bias toward low indices).
                                let u = (rng.next_u64() % 1000) as f64 / 1000.0;
                                let key_idx = ((u * u) * key_space as f64) as usize;
                                let key_idx = key_idx.min(key_space - 1);
                                let key = format!("ycsb:{key_idx:04}").into_bytes();
                                let is_read = (rng.next_u64() % 100) < u64::from(read_ratio_pct);

                                let op_id = op_counter.fetch_add(1, Ordering::Relaxed);
                                let t0 = Instant::now();
                                let invoke_ns = epoch.elapsed().as_nanos() as u64;
                                let (op, res) = if is_read {
                                    reads += 1;
                                    let val = cluster_ref
                                        .get_linearizable(&key, Duration::from_secs(5))
                                        .map_err(io::Error::other)?;
                                    (ClientOp::Get { key }, ClientResult::Value(val))
                                } else {
                                    writes += 1;
                                    let mut val = vec![b'w'; value_bytes];
                                    let tag = format!("c{cid}:s{step}:w{w_idx}");
                                    let tag_bytes = tag.as_bytes();
                                    let copy_len = tag_bytes.len().min(val.len());
                                    val[..copy_len].copy_from_slice(&tag_bytes[..copy_len]);
                                    cluster_ref
                                        .put(key.clone(), val.clone(), Duration::from_secs(5))
                                        .map_err(io::Error::other)?;
                                    (ClientOp::Put { key, value: val }, ClientResult::Ok)
                                };
                                let complete_ns = epoch.elapsed().as_nanos() as u64;
                                lats.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                                hist.lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push(HistoryEvent {
                                        op_id,
                                        client_id: cid + 1,
                                        invoke_ns,
                                        complete_ns,
                                        op,
                                        result: res,
                                    });
                            }
                            Ok((lats, reads, writes))
                        }));
                    }
                    handles
                        .into_iter()
                        .map(|h| {
                            h.join()
                                .map_err(|_| io::Error::other("ycsb worker panicked"))?
                        })
                        .collect()
                });

            let wall_seconds = w_start.elapsed().as_secs_f64();
            for item in thread_results {
                let (lats, r, w) = item?;
                all_lats.extend(lats);
                total_reads += r;
                total_writes += w;
            }
            all_lats.sort_by(|a, b| a.total_cmp(b));
            let total_ops = total_reads + total_writes;
            workloads.push(YcsbWorkloadMetrics {
                name: w_name,
                read_ratio_pct,
                ops: total_ops,
                reads: total_reads,
                writes: total_writes,
                wall_seconds,
                ops_per_sec: total_ops as f64 / wall_seconds.max(1e-9),
                p50_us: percentile(&all_lats, 0.50),
                p95_us: percentile(&all_lats, 0.95),
                p99_us: percentile(&all_lats, 0.99),
            });
        }

        // Verify strict linearizability across the entire concurrent multi-client history.
        let recorded = history.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let lin = verify_linearizability(&recorded);

        // Verify real TCP InstallSnapshot catch-up on a stopped + lagged follower.
        let leader = cluster
            .current_leader()
            .ok_or_else(|| io::Error::other("missing leader before snapshot catchup"))?;
        let follower = cluster
            .live_node_ids()
            .into_iter()
            .find(|&id| id != leader)
            .ok_or_else(|| io::Error::other("missing follower"))?;
        cluster.stop_node(follower);
        // Remove stopped follower's old state file so restart forces a full TCP InstallSnapshot.
        let _ = fs::remove_file(cluster.storage_path(follower));

        let mut last_idx = 0;
        for i in 0..8u32 {
            last_idx = cluster
                .put(
                    format!("snap-post:{i:02}").into_bytes(),
                    vec![b'z'; 96],
                    Duration::from_secs(5),
                )
                .map_err(io::Error::other)?;
        }
        let leader_snap_idx = {
            let l_node = cluster
                .node(leader)
                .ok_or_else(|| io::Error::other("leader missing"))?;
            let _ = l_node.compact_snapshot()?;
            l_node.status().snapshot_index
        };

        let catchup_start = Instant::now();
        cluster.restart_node(follower)?;
        let caught_up = cluster.wait_for_all_applied(last_idx, Duration::from_secs(5));
        let catchup_ms = catchup_start.elapsed().as_secs_f64() * 1000.0;
        let follower_status = cluster
            .node(follower)
            .map(|n| n.status())
            .ok_or_else(|| io::Error::other("follower missing after restart"))?;
        let leader_status = cluster
            .node(leader)
            .map(|n| n.status())
            .ok_or_else(|| io::Error::other("leader missing after catchup"))?;
        let snap_passed = caught_up
            && leader_snap_idx >= last_idx
            && follower_status.snapshots_installed >= 1
            && follower_status.kv_len == leader_status.kv_len;

        cluster.shutdown_all();

        let all_passed = lin.linearizable && snap_passed;
        Ok(ClusterYcsbReport {
            cluster_nodes: 3,
            clients,
            key_space,
            value_bytes,
            workloads,
            linearizability_verified: lin.linearizable,
            linearizability_ops_checked: lin.total_ops,
            linearizability_keys_checked: lin.keys_checked,
            linearizability_max_component: lin.max_component_size,
            snapshot_catchup: TcpSnapshotCatchupMetrics {
                leader_snapshot_index: leader_snap_idx,
                follower_snapshots_installed: follower_status.snapshots_installed,
                catchup_ms,
                converged_keys: follower_status.kv_len,
                passed: snap_passed,
            },
            all_passed,
        })
    })();

    let _ = fs::remove_dir_all(&dir);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn dkrr_v1_rpc_codec_roundtrips_all_six_rpc_types_and_rejects_bitflips() {
        let messages = vec![
            OutboundMessage {
                from: 1,
                to: 2,
                rpc: Rpc::RequestVoteReq(RequestVoteReq {
                    term: 4,
                    candidate_id: 1,
                    last_log_index: 12,
                    last_log_term: 3,
                }),
            },
            OutboundMessage {
                from: 2,
                to: 1,
                rpc: Rpc::RequestVoteResp(RequestVoteResp {
                    term: 4,
                    vote_granted: true,
                }),
            },
            OutboundMessage {
                from: 1,
                to: 3,
                rpc: Rpc::AppendEntriesReq(AppendEntriesReq {
                    term: 5,
                    leader_id: 1,
                    prev_log_index: 2,
                    prev_log_term: 4,
                    entries: vec![
                        LogEntry {
                            term: 5,
                            index: 3,
                            command: KvCommand::Noop,
                        },
                        LogEntry {
                            term: 5,
                            index: 4,
                            command: KvCommand::Put {
                                key: b"alpha".to_vec(),
                                value: vec![1, 2, 3, 255],
                            },
                        },
                        LogEntry {
                            term: 5,
                            index: 5,
                            command: KvCommand::Delete {
                                key: b"beta".to_vec(),
                            },
                        },
                    ],
                    leader_commit: 4,
                    heartbeat_seq: 9,
                }),
            },
            OutboundMessage {
                from: 3,
                to: 1,
                rpc: Rpc::AppendEntriesResp(AppendEntriesResp {
                    term: 5,
                    success: false,
                    match_index: 2,
                    conflict_term: Some(3),
                    conflict_index: 2,
                    heartbeat_seq: 9,
                }),
            },
            OutboundMessage {
                from: 1,
                to: 3,
                rpc: Rpc::InstallSnapshotReq(InstallSnapshotReq {
                    term: 6,
                    leader_id: 1,
                    last_included_index: 50,
                    last_included_term: 6,
                    offset: 128,
                    data: vec![0xAB; 64],
                    done: true,
                }),
            },
            OutboundMessage {
                from: 3,
                to: 1,
                rpc: Rpc::InstallSnapshotResp(InstallSnapshotResp {
                    term: 6,
                    accepted: true,
                    next_offset: 192,
                    last_included_index: 50,
                }),
            },
        ];

        for msg in &messages {
            let encoded = encode_raft_rpc_frame(msg).expect("encode");
            let mut cursor = Cursor::new(&encoded);
            let (from, rpc) = read_raft_rpc_frame(&mut cursor, DEFAULT_MAX_RAFT_RPC_BYTES)
                .expect("decode")
                .expect("some");
            assert_eq!(from, msg.from);
            assert_eq!(rpc, msg.rpc);
            assert!(read_raft_rpc_frame(&mut cursor, DEFAULT_MAX_RAFT_RPC_BYTES)
                .expect("eof")
                .is_none());

            // Corrupt a payload byte (after the 20-byte header) and confirm fail-closed CRC32 rejection.
            let mut corrupted = encoded.clone();
            let target = RPC_HEADER_LEN.min(corrupted.len() - 1);
            corrupted[target] ^= 0x04;
            let mut bad_cursor = Cursor::new(&corrupted);
            let err = read_raft_rpc_frame(&mut bad_cursor, DEFAULT_MAX_RAFT_RPC_BYTES)
                .expect_err("bitflip must fail");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
    }
}

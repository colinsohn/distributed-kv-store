//! Bounded-concurrency framed TCP server and client for `Store`.
//!
//! Uses dependency-free `std::net` TCP sockets with explicit per-connection read/write
//! timeouts, a strict `max_connections` cap (rejecting excess connections immediately with
//! `STATUS_ERR_OVERLOADED` without spawning threads), and `RwLock<Store>` so read requests
//! (`GET`, `STATS`) run concurrently while durable mutations (`PUT`, `DELETE`, `COMPACT`)
//! serialize safely through the single-writer WAL.

use crate::{
    protocol::{
        decode_compaction_stats, decode_server_stats, encode_compaction_stats, encode_server_stats,
        read_request, read_response, write_request, write_response, ProtocolError, Request,
        Response, ServerStats, DEFAULT_MAX_FRAME_BYTES, STATUS_ERR_BAD_REQUEST,
        STATUS_ERR_INTERNAL, STATUS_ERR_OVERLOADED, STATUS_ERR_TOO_LARGE,
    },
    CompactionStats, Store,
};
use std::{
    collections::HashMap,
    fmt,
    io::{self, BufReader, BufWriter},
    net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex, RwLock,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub read_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            read_timeout: Some(Duration::from_secs(10)),
            write_timeout: Some(Duration::from_secs(10)),
        }
    }
}

impl ServerConfig {
    pub fn validate(&self) -> io::Result<()> {
        if self.max_connections == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_connections must be >= 1",
            ));
        }
        if self.max_frame_bytes < 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_frame_bytes must be >= 64",
            ));
        }
        Ok(())
    }
}

struct ActiveConns {
    count: usize,
    next_id: u64,
    streams: HashMap<u64, TcpStream>,
}

struct ServerState {
    store: RwLock<Store>,
    config: ServerConfig,
    shutdown: AtomicBool,
    total_requests: AtomicU64,
    rejected_connections: AtomicU64,
    conns: Mutex<ActiveConns>,
    conns_cv: Condvar,
}

struct ConnectionGuard {
    state: Arc<ServerState>,
    conn_id: u64,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        let mut guard = self
            .state
            .conns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.streams.remove(&self.conn_id);
        guard.count = guard.count.saturating_sub(1);
        self.state.conns_cv.notify_all();
    }
}

/// Running TCP server handle. Dropping the handle triggers a clean shutdown.
pub struct ServerHandle {
    local_addr: SocketAddr,
    state: Arc<ServerState>,
    accept_thread: Option<JoinHandle<()>>,
}

impl ServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn stats(&self) -> io::Result<ServerStats> {
        collect_stats(&self.state)
    }

    fn stop_inner(&mut self) {
        if !self.state.shutdown.swap(true, Ordering::SeqCst) {
            let wake_addr = match self.local_addr.ip() {
                IpAddr::V4(ip) if ip.is_unspecified() => {
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.local_addr.port())
                }
                _ => self.local_addr,
            };
            let _ = TcpStream::connect_timeout(&wake_addr, Duration::from_millis(200));
        }

        // Unblock any active client reads immediately so workers exit deterministically.
        {
            let guard = self
                .state
                .conns
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for stream in guard.streams.values() {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }

        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }

        let mut guard = self
            .state
            .conns
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while guard.count > 0 {
            guard = self
                .state
                .conns_cv
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Gracefully stops accepting new connections, closes active sockets, and waits for
    /// all worker threads to exit so the underlying WAL lock is released cleanly.
    pub fn shutdown(mut self) {
        self.stop_inner();
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

pub struct KvServer;

impl KvServer {
    pub fn start(addr: SocketAddr, store: Store, config: ServerConfig) -> io::Result<ServerHandle> {
        config.validate()?;
        let listener = TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;

        let state = Arc::new(ServerState {
            store: RwLock::new(store),
            config,
            shutdown: AtomicBool::new(false),
            total_requests: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            conns: Mutex::new(ActiveConns {
                count: 0,
                next_id: 1,
                streams: HashMap::new(),
            }),
            conns_cv: Condvar::new(),
        });

        let accept_state = Arc::clone(&state);
        let accept_thread = thread::Builder::new()
            .name("kv-accept".into())
            .spawn(move || accept_loop(listener, accept_state))?;

        Ok(ServerHandle {
            local_addr,
            state,
            accept_thread: Some(accept_thread),
        })
    }
}

fn accept_loop(listener: TcpListener, state: Arc<ServerState>) {
    for incoming in listener.incoming() {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        let mut stream = match incoming {
            Ok(s) => s,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => {
                if state.shutdown.load(Ordering::Acquire) {
                    break;
                }
                continue;
            }
        };

        let _ = stream.set_nodelay(true);

        let permit_id = {
            let mut conns = state
                .conns
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.shutdown.load(Ordering::Acquire) {
                break;
            }
            if conns.count >= state.config.max_connections {
                state.rejected_connections.fetch_add(1, Ordering::Relaxed);
                None
            } else {
                let id = conns.next_id;
                conns.next_id = conns.next_id.wrapping_add(1);
                if let Ok(cloned) = stream.try_clone() {
                    conns.streams.insert(id, cloned);
                }
                conns.count += 1;
                Some(id)
            }
        };

        let Some(conn_id) = permit_id else {
            let _ = stream.set_write_timeout(Some(Duration::from_millis(250)));
            let _ = write_response(
                &mut stream,
                &Response::Error {
                    status: STATUS_ERR_OVERLOADED,
                    message: "server connection limit reached".into(),
                },
            );
            let _ = stream.shutdown(Shutdown::Write);
            continue;
        };

        let worker_state = Arc::clone(&state);
        let spawn_res = thread::Builder::new()
            .name(format!("kv-conn-{conn_id}"))
            .spawn(move || {
                let _guard = ConnectionGuard {
                    state: Arc::clone(&worker_state),
                    conn_id,
                };
                handle_connection(stream, &worker_state);
            });

        if spawn_res.is_err() {
            let mut conns = state
                .conns
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            conns.streams.remove(&conn_id);
            conns.count = conns.count.saturating_sub(1);
            state.conns_cv.notify_all();
        }
    }
}

fn handle_connection(stream: TcpStream, state: &ServerState) {
    let _ = stream.set_read_timeout(state.config.read_timeout);
    let _ = stream.set_write_timeout(state.config.write_timeout);

    let Ok(read_stream) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(read_stream);
    let mut writer = BufWriter::new(stream);

    loop {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        let req = match read_request(&mut reader, state.config.max_frame_bytes) {
            Ok(Some(req)) => req,
            Ok(None) => break,
            Err(ProtocolError::FrameTooLarge { len, max }) => {
                let _ = write_response(
                    &mut writer,
                    &Response::Error {
                        status: STATUS_ERR_TOO_LARGE,
                        message: format!("frame body length {len} exceeds maximum {max}"),
                    },
                );
                break;
            }
            Err(ProtocolError::InvalidFrame(msg)) => {
                let _ = write_response(
                    &mut writer,
                    &Response::Error {
                        status: STATUS_ERR_BAD_REQUEST,
                        message: msg,
                    },
                );
                break;
            }
            Err(ProtocolError::Io(_)) => break,
        };

        state.total_requests.fetch_add(1, Ordering::Relaxed);
        let resp = dispatch_request(req, state);
        if write_response(&mut writer, &resp).is_err() {
            break;
        }
    }
}

fn collect_stats(state: &ServerState) -> io::Result<ServerStats> {
    let store = state
        .store
        .read()
        .map_err(|_| io::Error::other("store lock poisoned"))?;
    let active = state
        .conns
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .count as u64;
    Ok(ServerStats {
        live_entries: store.len() as u64,
        wal_bytes: store.wal_len()?,
        active_connections: active,
        total_requests: state.total_requests.load(Ordering::Relaxed),
        rejected_connections: state.rejected_connections.load(Ordering::Relaxed),
    })
}

fn dispatch_request(req: Request, state: &ServerState) -> Response {
    match req {
        Request::Ping => Response::Ok(b"PONG".to_vec()),
        Request::Get { key } => {
            if key.is_empty() {
                return Response::Error {
                    status: STATUS_ERR_BAD_REQUEST,
                    message: "key must not be empty".into(),
                };
            }
            let Ok(store) = state.store.read() else {
                return Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: "store lock poisoned".into(),
                };
            };
            match store.get(&key) {
                Some(val) => Response::Ok(val.to_vec()),
                None => Response::NotFound,
            }
        }
        Request::Put { key, value } => {
            let Ok(mut store) = state.store.write() else {
                return Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: "store lock poisoned".into(),
                };
            };
            match store.put(&key, &value) {
                Ok(()) => Response::Ok(Vec::new()),
                Err(err) if err.kind() == io::ErrorKind::InvalidInput => Response::Error {
                    status: STATUS_ERR_BAD_REQUEST,
                    message: err.to_string(),
                },
                Err(err) => Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: err.to_string(),
                },
            }
        }
        Request::Delete { key } => {
            let Ok(mut store) = state.store.write() else {
                return Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: "store lock poisoned".into(),
                };
            };
            match store.delete(&key) {
                Ok(removed) => Response::Ok(vec![u8::from(removed)]),
                Err(err) if err.kind() == io::ErrorKind::InvalidInput => Response::Error {
                    status: STATUS_ERR_BAD_REQUEST,
                    message: err.to_string(),
                },
                Err(err) => Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: err.to_string(),
                },
            }
        }
        Request::Compact => {
            let Ok(mut store) = state.store.write() else {
                return Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: "store lock poisoned".into(),
                };
            };
            match store.compact() {
                Ok(stats) => Response::Ok(encode_compaction_stats(stats)),
                Err(err) => Response::Error {
                    status: STATUS_ERR_INTERNAL,
                    message: err.to_string(),
                },
            }
        }
        Request::Stats => match collect_stats(state) {
            Ok(stats) => Response::Ok(encode_server_stats(stats)),
            Err(err) => Response::Error {
                status: STATUS_ERR_INTERNAL,
                message: err.to_string(),
            },
        },
    }
}

#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    Protocol(ProtocolError),
    BadRequest(String),
    TooLarge(String),
    Overloaded(String),
    ServerInternal(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Protocol(err) => write!(f, "protocol error: {err}"),
            Self::BadRequest(msg) => write!(f, "bad request: {msg}"),
            Self::TooLarge(msg) => write!(f, "frame too large: {msg}"),
            Self::Overloaded(msg) => write!(f, "server overloaded: {msg}"),
            Self::ServerInternal(msg) => write!(f, "server internal error: {msg}"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<io::Error> for ClientError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<ProtocolError> for ClientError {
    fn from(err: ProtocolError) -> Self {
        Self::Protocol(err)
    }
}

/// Persistent keep-alive TCP client speaking the `DKVP` v1 framed binary protocol.
pub struct KvClient {
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
}

impl KvClient {
    pub fn connect(addr: SocketAddr) -> io::Result<Self> {
        Self::connect_timeout(addr, Duration::from_secs(5))
    }

    pub fn connect_timeout(addr: SocketAddr, timeout: Duration) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let read_clone = stream.try_clone()?;
        Ok(Self {
            reader: BufReader::new(read_clone),
            writer: BufWriter::new(stream),
        })
    }

    fn round_trip(&mut self, req: &Request) -> Result<Response, ClientError> {
        if let Err(write_err) = write_request(&mut self.writer, req) {
            if matches!(
                write_err.kind(),
                io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
            ) {
                if let Ok(resp) = read_response(&mut self.reader, DEFAULT_MAX_FRAME_BYTES) {
                    return map_error_response(resp);
                }
            }
            return Err(ClientError::Io(write_err));
        }
        let resp = read_response(&mut self.reader, DEFAULT_MAX_FRAME_BYTES)?;
        map_error_response(resp)
    }

    pub fn ping(&mut self) -> Result<(), ClientError> {
        match self.round_trip(&Request::Ping)? {
            Response::Ok(body) if body == b"PONG" => Ok(()),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected PING response: {other:?}"
            )))),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        match self.round_trip(&Request::Get { key: key.to_vec() })? {
            Response::Ok(val) => Ok(Some(val)),
            Response::NotFound => Ok(None),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected GET response: {other:?}"
            )))),
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        match self.round_trip(&Request::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })? {
            Response::Ok(_) => Ok(()),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected PUT response: {other:?}"
            )))),
        }
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<bool, ClientError> {
        match self.round_trip(&Request::Delete { key: key.to_vec() })? {
            Response::Ok(body) if body.len() == 1 => Ok(body[0] != 0),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected DELETE response: {other:?}"
            )))),
        }
    }

    pub fn compact(&mut self) -> Result<CompactionStats, ClientError> {
        match self.round_trip(&Request::Compact)? {
            Response::Ok(body) => Ok(decode_compaction_stats(&body)?),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected COMPACT response: {other:?}"
            )))),
        }
    }

    pub fn stats(&mut self) -> Result<ServerStats, ClientError> {
        match self.round_trip(&Request::Stats)? {
            Response::Ok(body) => Ok(decode_server_stats(&body)?),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unexpected STATS response: {other:?}"
            )))),
        }
    }
}

fn map_error_response(resp: Response) -> Result<Response, ClientError> {
    match resp {
        Response::Error { status, message } => match status {
            STATUS_ERR_BAD_REQUEST => Err(ClientError::BadRequest(message)),
            STATUS_ERR_TOO_LARGE => Err(ClientError::TooLarge(message)),
            STATUS_ERR_OVERLOADED => Err(ClientError::Overloaded(message)),
            STATUS_ERR_INTERNAL => Err(ClientError::ServerInternal(message)),
            other => Err(ClientError::Protocol(ProtocolError::InvalidFrame(format!(
                "unknown server error status {other}: {message}"
            )))),
        },
        ok => Ok(ok),
    }
}

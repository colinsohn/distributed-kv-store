//! Binary length-prefixed wire protocol (`DKVP` v1) for single-node TCP access.
//!
//! Every request and response begins with a fixed 12-byte header:
//! `[magic: 4 bytes "DKVP"][version: u8 = 1][code: u8][reserved: u16 LE = 0][body_len: u32 LE]`
//! followed by `body_len` payload bytes. Readers validate magic, version, and
//! `body_len <= max_frame_bytes` strictly *before* allocating payload buffers.

use crate::{CompactionStats, MAX_FIELD};
use std::{
    fmt,
    io::{self, Read, Write},
};

pub const PROTOCOL_MAGIC: &[u8; 4] = b"DKVP";
pub const PROTOCOL_VERSION: u8 = 1;
pub const FRAME_HEADER_BYTES: usize = 12;

/// Default maximum wire frame body size (enough for a max-sized PUT key+value + 8-byte header).
pub const DEFAULT_MAX_FRAME_BYTES: usize = (2 * MAX_FIELD) + 16;

// Request opcodes.
pub const REQ_PING: u8 = 1;
pub const REQ_GET: u8 = 2;
pub const REQ_PUT: u8 = 3;
pub const REQ_DELETE: u8 = 4;
pub const REQ_COMPACT: u8 = 5;
pub const REQ_STATS: u8 = 6;

// Response status codes.
pub const STATUS_OK: u8 = 0;
pub const STATUS_NOT_FOUND: u8 = 1;
pub const STATUS_ERR_BAD_REQUEST: u8 = 2;
pub const STATUS_ERR_TOO_LARGE: u8 = 3;
pub const STATUS_ERR_OVERLOADED: u8 = 4;
pub const STATUS_ERR_INTERNAL: u8 = 5;

/// Snapshot of runtime statistics returned by `Request::Stats`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerStats {
    pub live_entries: u64,
    pub wal_bytes: u64,
    pub active_connections: u64,
    pub total_requests: u64,
    pub rejected_connections: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Ping,
    Get { key: Vec<u8> },
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Compact,
    Stats,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Ok(Vec<u8>),
    NotFound,
    Error { status: u8, message: String },
}

#[derive(Debug)]
pub enum ProtocolError {
    Io(io::Error),
    InvalidFrame(String),
    FrameTooLarge { len: usize, max: usize },
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::InvalidFrame(msg) => write!(f, "invalid protocol frame: {msg}"),
            Self::FrameTooLarge { len, max } => {
                write!(f, "frame body length {len} exceeds maximum {max}")
            }
        }
    }
}

impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for ProtocolError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

fn read_u32_le(bytes: &[u8], offset: usize) -> Result<u32, ProtocolError> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| ProtocolError::InvalidFrame("truncated u32 field".into()))?;
    Ok(u32::from_le_bytes(slice.try_into().expect("4-byte u32")))
}

fn read_u64_le(bytes: &[u8], offset: usize) -> Result<u64, ProtocolError> {
    let slice = bytes
        .get(offset..offset + 8)
        .ok_or_else(|| ProtocolError::InvalidFrame("truncated u64 field".into()))?;
    Ok(u64::from_le_bytes(slice.try_into().expect("8-byte u64")))
}

fn write_raw_frame<W: Write>(writer: &mut W, code: u8, body: &[u8]) -> io::Result<()> {
    let body_len = u32::try_from(body.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame body exceeds u32::MAX"))?;
    let mut header = [0u8; FRAME_HEADER_BYTES];
    header[0..4].copy_from_slice(PROTOCOL_MAGIC);
    header[4] = PROTOCOL_VERSION;
    header[5] = code;
    header[6..8].copy_from_slice(&0u16.to_le_bytes());
    header[8..12].copy_from_slice(&body_len.to_le_bytes());
    writer.write_all(&header)?;
    if !body.is_empty() {
        writer.write_all(body)?;
    }
    writer.flush()
}

/// Reads a raw `(code, body)` frame. Returns `Ok(None)` strictly on a clean EOF before
/// any header byte of the next frame has arrived.
fn read_raw_frame<R: Read>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> Result<Option<(u8, Vec<u8>)>, ProtocolError> {
    let mut header = [0u8; FRAME_HEADER_BYTES];
    let mut read_so_far = 0usize;
    while read_so_far < FRAME_HEADER_BYTES {
        match reader.read(&mut header[read_so_far..]) {
            Ok(0) => {
                if read_so_far == 0 {
                    return Ok(None);
                }
                return Err(ProtocolError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated frame header",
                )));
            }
            Ok(n) => read_so_far += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(ProtocolError::Io(err)),
        }
    }

    if &header[0..4] != PROTOCOL_MAGIC {
        return Err(ProtocolError::InvalidFrame("bad protocol magic".into()));
    }
    if header[4] != PROTOCOL_VERSION {
        return Err(ProtocolError::InvalidFrame(format!(
            "unsupported protocol version {}",
            header[4]
        )));
    }
    let code = header[5];
    let body_len = u32::from_le_bytes(header[8..12].try_into().expect("4-byte body_len")) as usize;
    if body_len > max_frame_bytes {
        return Err(ProtocolError::FrameTooLarge {
            len: body_len,
            max: max_frame_bytes,
        });
    }

    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        reader.read_exact(&mut body)?;
    }
    Ok(Some((code, body)))
}

pub fn write_request<W: Write>(writer: &mut W, req: &Request) -> io::Result<()> {
    match req {
        Request::Ping => write_raw_frame(writer, REQ_PING, &[]),
        Request::Get { key } => {
            let mut body = Vec::with_capacity(4 + key.len());
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(key);
            write_raw_frame(writer, REQ_GET, &body)
        }
        Request::Put { key, value } => {
            let mut body = Vec::with_capacity(8 + key.len() + value.len());
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(&(value.len() as u32).to_le_bytes());
            body.extend_from_slice(key);
            body.extend_from_slice(value);
            write_raw_frame(writer, REQ_PUT, &body)
        }
        Request::Delete { key } => {
            let mut body = Vec::with_capacity(4 + key.len());
            body.extend_from_slice(&(key.len() as u32).to_le_bytes());
            body.extend_from_slice(key);
            write_raw_frame(writer, REQ_DELETE, &body)
        }
        Request::Compact => write_raw_frame(writer, REQ_COMPACT, &[]),
        Request::Stats => write_raw_frame(writer, REQ_STATS, &[]),
    }
}

pub fn read_request<R: Read>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> Result<Option<Request>, ProtocolError> {
    let Some((code, body)) = read_raw_frame(reader, max_frame_bytes)? else {
        return Ok(None);
    };
    let req = match code {
        REQ_PING => {
            if !body.is_empty() {
                return Err(ProtocolError::InvalidFrame(
                    "PING body must be empty".into(),
                ));
            }
            Request::Ping
        }
        REQ_GET => {
            let key_len = read_u32_le(&body, 0)? as usize;
            if body.len() != 4 + key_len {
                return Err(ProtocolError::InvalidFrame("malformed GET body".into()));
            }
            Request::Get {
                key: body[4..].to_vec(),
            }
        }
        REQ_PUT => {
            let key_len = read_u32_le(&body, 0)? as usize;
            let val_len = read_u32_le(&body, 4)? as usize;
            let expected = 8usize
                .checked_add(key_len)
                .and_then(|n| n.checked_add(val_len))
                .ok_or_else(|| ProtocolError::InvalidFrame("PUT length overflow".into()))?;
            if body.len() != expected {
                return Err(ProtocolError::InvalidFrame("malformed PUT body".into()));
            }
            Request::Put {
                key: body[8..8 + key_len].to_vec(),
                value: body[8 + key_len..].to_vec(),
            }
        }
        REQ_DELETE => {
            let key_len = read_u32_le(&body, 0)? as usize;
            if body.len() != 4 + key_len {
                return Err(ProtocolError::InvalidFrame("malformed DELETE body".into()));
            }
            Request::Delete {
                key: body[4..].to_vec(),
            }
        }
        REQ_COMPACT => {
            if !body.is_empty() {
                return Err(ProtocolError::InvalidFrame(
                    "COMPACT body must be empty".into(),
                ));
            }
            Request::Compact
        }
        REQ_STATS => {
            if !body.is_empty() {
                return Err(ProtocolError::InvalidFrame(
                    "STATS body must be empty".into(),
                ));
            }
            Request::Stats
        }
        other => {
            return Err(ProtocolError::InvalidFrame(format!(
                "unknown request opcode {other}"
            )));
        }
    };
    Ok(Some(req))
}

pub fn write_response<W: Write>(writer: &mut W, resp: &Response) -> io::Result<()> {
    match resp {
        Response::Ok(body) => write_raw_frame(writer, STATUS_OK, body),
        Response::NotFound => write_raw_frame(writer, STATUS_NOT_FOUND, &[]),
        Response::Error { status, message } => write_raw_frame(writer, *status, message.as_bytes()),
    }
}

pub fn read_response<R: Read>(
    reader: &mut R,
    max_frame_bytes: usize,
) -> Result<Response, ProtocolError> {
    let Some((status, body)) = read_raw_frame(reader, max_frame_bytes)? else {
        return Err(ProtocolError::Io(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "connection closed before response frame",
        )));
    };
    match status {
        STATUS_OK => Ok(Response::Ok(body)),
        STATUS_NOT_FOUND => Ok(Response::NotFound),
        STATUS_ERR_BAD_REQUEST
        | STATUS_ERR_TOO_LARGE
        | STATUS_ERR_OVERLOADED
        | STATUS_ERR_INTERNAL => Ok(Response::Error {
            status,
            message: String::from_utf8_lossy(&body).into_owned(),
        }),
        other => Err(ProtocolError::InvalidFrame(format!(
            "unknown response status {other}"
        ))),
    }
}

pub fn encode_compaction_stats(stats: CompactionStats) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(&(stats.live_entries as u64).to_le_bytes());
    out.extend_from_slice(&stats.bytes_before.to_le_bytes());
    out.extend_from_slice(&stats.bytes_after.to_le_bytes());
    out
}

pub fn decode_compaction_stats(body: &[u8]) -> Result<CompactionStats, ProtocolError> {
    if body.len() != 24 {
        return Err(ProtocolError::InvalidFrame(
            "invalid compaction stats body".into(),
        ));
    }
    Ok(CompactionStats {
        live_entries: read_u64_le(body, 0)? as usize,
        bytes_before: read_u64_le(body, 8)?,
        bytes_after: read_u64_le(body, 16)?,
    })
}

pub fn encode_server_stats(stats: ServerStats) -> Vec<u8> {
    let mut out = Vec::with_capacity(40);
    out.extend_from_slice(&stats.live_entries.to_le_bytes());
    out.extend_from_slice(&stats.wal_bytes.to_le_bytes());
    out.extend_from_slice(&stats.active_connections.to_le_bytes());
    out.extend_from_slice(&stats.total_requests.to_le_bytes());
    out.extend_from_slice(&stats.rejected_connections.to_le_bytes());
    out
}

pub fn decode_server_stats(body: &[u8]) -> Result<ServerStats, ProtocolError> {
    if body.len() != 40 {
        return Err(ProtocolError::InvalidFrame(
            "invalid server stats body".into(),
        ));
    }
    Ok(ServerStats {
        live_entries: read_u64_le(body, 0)?,
        wal_bytes: read_u64_le(body, 8)?,
        active_connections: read_u64_le(body, 16)?,
        total_requests: read_u64_le(body, 24)?,
        rejected_connections: read_u64_le(body, 32)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn round_trip_all_request_variants() {
        let requests = vec![
            Request::Ping,
            Request::Get {
                key: vec![0, 1, 255],
            },
            Request::Put {
                key: b"alpha".to_vec(),
                value: vec![10, 0, 255, 42],
            },
            Request::Delete {
                key: b"alpha".to_vec(),
            },
            Request::Compact,
            Request::Stats,
        ];
        let mut wire = Vec::new();
        for req in &requests {
            write_request(&mut wire, req).unwrap();
        }
        let mut cursor = Cursor::new(wire);
        for expected in &requests {
            let decoded = read_request(&mut cursor, DEFAULT_MAX_FRAME_BYTES)
                .unwrap()
                .expect("expected request frame");
            assert_eq!(&decoded, expected);
        }
        assert!(read_request(&mut cursor, DEFAULT_MAX_FRAME_BYTES)
            .unwrap()
            .is_none());
    }

    #[test]
    fn rejects_oversized_frame_without_allocating_body() {
        let mut header = [0u8; FRAME_HEADER_BYTES];
        header[0..4].copy_from_slice(PROTOCOL_MAGIC);
        header[4] = PROTOCOL_VERSION;
        header[5] = REQ_PUT;
        header[8..12].copy_from_slice(&(100_000_000u32).to_le_bytes());

        let mut cursor = Cursor::new(header);
        let err = read_request(&mut cursor, 256).unwrap_err();
        match err {
            ProtocolError::FrameTooLarge { len, max } => {
                assert_eq!(len, 100_000_000);
                assert_eq!(max, 256);
            }
            other => panic!("expected FrameTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn rejects_bad_magic_and_truncated_header() {
        let mut bad = Cursor::new(b"HTTP/1.1 200 OK\r\n");
        assert!(matches!(
            read_request(&mut bad, 1024),
            Err(ProtocolError::InvalidFrame(_))
        ));

        let mut short = Cursor::new(b"DKVP\x01");
        assert!(matches!(
            read_request(&mut short, 1024),
            Err(ProtocolError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof
        ));
    }

    #[test]
    fn round_trip_stats_and_compaction_payloads() {
        let c = CompactionStats {
            live_entries: 42,
            bytes_before: 8192,
            bytes_after: 1024,
        };
        assert_eq!(
            decode_compaction_stats(&encode_compaction_stats(c)).unwrap(),
            c
        );

        let s = ServerStats {
            live_entries: 10,
            wal_bytes: 2048,
            active_connections: 3,
            total_requests: 99,
            rejected_connections: 2,
        };
        assert_eq!(decode_server_stats(&encode_server_stats(s)).unwrap(), s);
    }
}

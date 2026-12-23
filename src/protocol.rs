use std::io::{Read, Write};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::rdma::{RdmaDeviceInfo, RdmaEndpoint};

pub const PROTOCOL_VERSION: u32 = 1;
pub const STREAM_MAGIC: &[u8; 8] = b"TBCP0001";

pub const FRAME_JSON: u8 = 0x01;
pub const FRAME_ACK_CREDIT: u8 = 0x02;
pub const FRAME_NACK: u8 = 0x03;
pub const FRAME_TCP_CHUNK: u8 = 0x04;
pub const FRAME_STREAM_EOF: u8 = 0x05;
pub const FRAME_DONE: u8 = 0x06;

pub const CHUNK_FOOTER_MAGIC: u32 = 0x5442_4350; // "TBCP"
pub const CHUNK_FOOTER_LEN: usize = 32;

pub const CHUNK_FLAG_FILE: u16 = 0;
pub const CHUNK_FLAG_PACKED: u16 = 1;
pub const CHUNK_FLAG_BENCH: u16 = 2;
pub const CHUNK_FLAG_STREAM: u16 = 3;
pub const CHUNK_FLAG_UNVERIFIED: u16 = 1 << 8;

/// Maximum control frame size (64 MiB — supports huge directory manifests).
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IoMode {
    Auto,
    Direct,
    Buffered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Overwrite,
    Update,
    Checksum,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub id: u32,
    pub rel_path: String,
    pub kind: EntryKind,
    pub size: u64,
    pub mode: u32,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
    /// Populated only when SyncMode::Checksum is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_hash: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    Rdma,
    Tcp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchKind {
    Ram,
    Disk,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CtrlMsg {
    Hello {
        version: u32,
        hostname: String,
        os_version: String,
        rdma_available: bool,
        rdma_error: Option<String>,
        tb_bridge_active: Option<bool>,
        devices: Vec<RdmaDeviceInfo>,
    },
    ProbeOpen {
        dev_name: String,
        sgid_index: u16,
        peer_endpoint: RdmaEndpoint,
        token: u64,
    },
    ProbeReady {
        endpoint: RdmaEndpoint,
    },
    ProbeFail {
        reason: String,
    },
    ProbeGo,
    ProbeResult {
        ok: bool,
        rtt_us: Option<u64>,
        reason: Option<String>,
    },
    OpenRails {
        /// `(dev_name, sgid_index)` on the remote peer.
        devices: Vec<(String, u16)>,
        num_slots: u32,
        slot_bytes: u32,
        max_wr: u32,
        /// True if remote will be receiving data (pre-posts recv ring after connect).
        remote_is_receiver: bool,
    },
    RailsReady {
        endpoints: Vec<RdmaEndpoint>,
        num_slots: u32,
        slot_stride: u32,
    },
    ConnectRails {
        endpoints: Vec<RdmaEndpoint>,
        #[serde(default)]
        initial_credits: Vec<u32>,
    },
    RailsConnected {
        initial_credits: Vec<u32>,
    },
    PushInit {
        dest: String,
        dest_is_dir: bool,
        transport: TransportKind,
        chunk_size: u32,
        io_mode: IoMode,
        io_threads: u32,
        verify: bool,
        sync_mode: SyncMode,
        dry_run: bool,
        entries: Vec<ManifestEntry>,
    },
    PushPlan {
        skip_file_ids: Vec<u32>,
    },
    PushStreamInit {
        dest: String,
        transport: TransportKind,
        chunk_size: u32,
        io_mode: IoMode,
        verify: bool,
    },
    StreamReady,
    PullInit {
        sources: Vec<String>,
        transport: TransportKind,
        chunk_size: u32,
        io_mode: IoMode,
        io_threads: u32,
        verify: bool,
        sync_mode: SyncMode,
        dry_run: bool,
    },
    PullManifest {
        dest_is_dir: bool,
        entries: Vec<ManifestEntry>,
    },
    BenchInit {
        kind: BenchKind,
        transport: TransportKind,
        total_bytes: u64,
        chunk_size: u32,
        io_mode: IoMode,
        io_threads: u32,
        verify: bool,
    },
    BenchReady,
    DoctorDone,
    Error {
        message: String,
    },
}

#[derive(Clone, Debug)]
pub enum Frame {
    Json(CtrlMsg),
    AckCredit {
        rail_id: u16,
        credit_delta: u16,
        chunk_ids: Vec<u64>,
    },
    Nack {
        rail_id: u16,
        credit_delta: u16,
        chunk_ids: Vec<u64>,
    },
    TcpChunk {
        chunk_id: u64,
        flags: u16,
        xxh3: u64,
        payload: Vec<u8>,
    },
    StreamEof {
        total_chunks: u64,
        total_bytes: u64,
    },
    Done {
        total_bytes: u64,
        retransmits: u64,
        elapsed_ns: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkFooter {
    pub magic: u32,
    pub flags: u16,
    pub rail_id: u16,
    pub chunk_id: u64,
    pub payload_len: u32,
    pub reserved: u32,
    pub xxh3: u64,
}

impl ChunkFooter {
    pub fn new(chunk_id: u64, flags: u16, rail_id: u16, payload_len: u32, xxh3: u64) -> Self {
        Self {
            magic: CHUNK_FOOTER_MAGIC,
            flags,
            rail_id,
            chunk_id,
            payload_len,
            reserved: 0,
            xxh3,
        }
    }

    pub fn write_to(&self, dst: &mut [u8]) {
        debug_assert!(dst.len() >= CHUNK_FOOTER_LEN);
        dst[0..4].copy_from_slice(&self.magic.to_le_bytes());
        dst[4..6].copy_from_slice(&self.flags.to_le_bytes());
        dst[6..8].copy_from_slice(&self.rail_id.to_le_bytes());
        dst[8..16].copy_from_slice(&self.chunk_id.to_le_bytes());
        dst[16..20].copy_from_slice(&self.payload_len.to_le_bytes());
        dst[20..24].copy_from_slice(&self.reserved.to_le_bytes());
        dst[24..32].copy_from_slice(&self.xxh3.to_le_bytes());
    }

    pub fn read_from(src: &[u8]) -> Option<Self> {
        if src.len() < CHUNK_FOOTER_LEN {
            return None;
        }
        let magic = u32::from_le_bytes(src[0..4].try_into().ok()?);
        if magic != CHUNK_FOOTER_MAGIC {
            return None;
        }
        Some(Self {
            magic,
            flags: u16::from_le_bytes(src[4..6].try_into().ok()?),
            rail_id: u16::from_le_bytes(src[6..8].try_into().ok()?),
            chunk_id: u64::from_le_bytes(src[8..16].try_into().ok()?),
            payload_len: u32::from_le_bytes(src[16..20].try_into().ok()?),
            reserved: u32::from_le_bytes(src[20..24].try_into().ok()?),
            xxh3: u64::from_le_bytes(src[24..32].try_into().ok()?),
        })
    }

    pub fn is_verified(&self) -> bool {
        (self.flags & CHUNK_FLAG_UNVERIFIED) == 0
    }
}

pub fn write_magic<W: Write>(w: &mut W) -> Result<()> {
    w.write_all(STREAM_MAGIC)?;
    w.flush()?;
    Ok(())
}

pub fn read_magic<R: Read>(r: &mut R) -> Result<()> {
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf).context(
        "failed to read tbcp handshake from remote (is `tbcp` installed on the remote Mac?)",
    )?;
    if &buf != STREAM_MAGIC {
        let printable: String = buf
            .iter()
            .map(|&b| if b.is_ascii_graphic() || b == b' ' { b as char } else { '.' })
            .collect();
        bail!(
            "unexpected handshake bytes from remote (got {:?} / {:?}) — check if remote shell printed output to stdout",
            buf,
            printable
        );
    }
    Ok(())
}

pub fn write_frame<W: Write>(w: &mut W, frame: &Frame) -> Result<()> {
    match frame {
        Frame::Json(msg) => {
            let body = serde_json::to_vec(msg)?;
            let len = body.len() as u32;
            let mut hdr = [0u8; 5];
            hdr[0] = FRAME_JSON;
            hdr[1..5].copy_from_slice(&len.to_le_bytes());
            w.write_all(&hdr)?;
            w.write_all(&body)?;
        }
        Frame::AckCredit {
            rail_id,
            credit_delta,
            chunk_ids,
        }
        | Frame::Nack {
            rail_id,
            credit_delta,
            chunk_ids,
        } => {
            let tag = match frame {
                Frame::AckCredit { .. } => FRAME_ACK_CREDIT,
                _ => FRAME_NACK,
            };
            let body_len = 8 + chunk_ids.len() * 8;
            let mut buf = Vec::with_capacity(5 + body_len);
            buf.push(tag);
            buf.extend_from_slice(&(body_len as u32).to_le_bytes());
            buf.extend_from_slice(&rail_id.to_le_bytes());
            buf.extend_from_slice(&credit_delta.to_le_bytes());
            buf.extend_from_slice(&(chunk_ids.len() as u32).to_le_bytes());
            for &id in chunk_ids {
                buf.extend_from_slice(&id.to_le_bytes());
            }
            w.write_all(&buf)?;
        }
        Frame::TcpChunk {
            chunk_id,
            flags,
            xxh3,
            payload,
        } => {
            let body_len = 22 + payload.len();
            let mut hdr = [0u8; 27];
            hdr[0] = FRAME_TCP_CHUNK;
            hdr[1..5].copy_from_slice(&(body_len as u32).to_le_bytes());
            hdr[5..13].copy_from_slice(&chunk_id.to_le_bytes());
            hdr[13..15].copy_from_slice(&flags.to_le_bytes());
            hdr[15..19].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            hdr[19..27].copy_from_slice(&xxh3.to_le_bytes());
            w.write_all(&hdr)?;
            w.write_all(payload)?;
        }
        Frame::StreamEof {
            total_chunks,
            total_bytes,
        } => {
            let mut buf = [0u8; 21];
            buf[0] = FRAME_STREAM_EOF;
            buf[1..5].copy_from_slice(&16u32.to_le_bytes());
            buf[5..13].copy_from_slice(&total_chunks.to_le_bytes());
            buf[13..21].copy_from_slice(&total_bytes.to_le_bytes());
            w.write_all(&buf)?;
        }
        Frame::Done {
            total_bytes,
            retransmits,
            elapsed_ns,
        } => {
            let mut buf = [0u8; 29];
            buf[0] = FRAME_DONE;
            buf[1..5].copy_from_slice(&24u32.to_le_bytes());
            buf[5..13].copy_from_slice(&total_bytes.to_le_bytes());
            buf[13..21].copy_from_slice(&retransmits.to_le_bytes());
            buf[21..29].copy_from_slice(&elapsed_ns.to_le_bytes());
            w.write_all(&buf)?;
        }
    }
    w.flush()?;
    Ok(())
}

pub fn read_frame<R: Read>(r: &mut R) -> Result<Frame> {
    let mut hdr = [0u8; 5];
    r.read_exact(&mut hdr)
        .context("control channel closed unexpectedly")?;
    let tag = hdr[0];
    let len = u32::from_le_bytes(hdr[1..5].try_into().unwrap()) as usize;
    if len > MAX_FRAME_LEN {
        bail!("control frame too large ({len} bytes)");
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)
        .context("truncated control frame from peer")?;

    match tag {
        FRAME_JSON => {
            let msg: CtrlMsg = serde_json::from_slice(&body)
                .context("failed to decode JSON control message")?;
            Ok(Frame::Json(msg))
        }
        FRAME_ACK_CREDIT | FRAME_NACK => {
            if body.len() < 8 {
                bail!("malformed ack/nack frame");
            }
            let rail_id = u16::from_le_bytes(body[0..2].try_into().unwrap());
            let credit_delta = u16::from_le_bytes(body[2..4].try_into().unwrap());
            let count = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
            if body.len() != 8 + count * 8 {
                bail!("malformed ack/nack chunk_id list");
            }
            let mut chunk_ids = Vec::with_capacity(count);
            for i in 0..count {
                let off = 8 + i * 8;
                chunk_ids.push(u64::from_le_bytes(body[off..off + 8].try_into().unwrap()));
            }
            if tag == FRAME_ACK_CREDIT {
                Ok(Frame::AckCredit {
                    rail_id,
                    credit_delta,
                    chunk_ids,
                })
            } else {
                Ok(Frame::Nack {
                    rail_id,
                    credit_delta,
                    chunk_ids,
                })
            }
        }
        FRAME_TCP_CHUNK => {
            if body.len() < 22 {
                bail!("malformed tcp chunk frame");
            }
            let chunk_id = u64::from_le_bytes(body[0..8].try_into().unwrap());
            let flags = u16::from_le_bytes(body[8..10].try_into().unwrap());
            let payload_len = u32::from_le_bytes(body[10..14].try_into().unwrap()) as usize;
            let xxh3 = u64::from_le_bytes(body[14..22].try_into().unwrap());
            if body.len() != 22 + payload_len {
                bail!("malformed tcp chunk payload length");
            }
            let payload = body[22..].to_vec();
            Ok(Frame::TcpChunk {
                chunk_id,
                flags,
                xxh3,
                payload,
            })
        }
        FRAME_STREAM_EOF => {
            if body.len() != 16 {
                bail!("malformed stream eof frame");
            }
            Ok(Frame::StreamEof {
                total_chunks: u64::from_le_bytes(body[0..8].try_into().unwrap()),
                total_bytes: u64::from_le_bytes(body[8..16].try_into().unwrap()),
            })
        }
        FRAME_DONE => {
            if body.len() != 24 {
                bail!("malformed done frame");
            }
            Ok(Frame::Done {
                total_bytes: u64::from_le_bytes(body[0..8].try_into().unwrap()),
                retransmits: u64::from_le_bytes(body[8..16].try_into().unwrap()),
                elapsed_ns: u64::from_le_bytes(body[16..24].try_into().unwrap()),
            })
        }
        other => bail!("unknown control frame tag: 0x{other:02x}"),
    }
}

pub fn write_ctrl<W: Write>(w: &mut W, msg: &CtrlMsg) -> Result<()> {
    write_frame(w, &Frame::Json(msg.clone()))
}

pub fn read_ctrl<R: Read>(r: &mut R) -> Result<CtrlMsg> {
    match read_frame(r)? {
        Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
        Frame::Json(msg) => Ok(msg),
        other => bail!("expected JSON control message, got {other:?}"),
    }
}

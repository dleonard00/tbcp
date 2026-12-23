use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use xxhash_rust::xxh3::xxh3_64;

use crate::control::{ControlReader, ControlWriter};
use crate::io_engine::{create_part_file, finalize_part_file, open_for_read, pread_exact, pwrite_exact};
use crate::planner::{ChunkTask, PACKED_ITEM_HDR_LEN};
use crate::protocol::{
    CHUNK_FLAG_BENCH, CHUNK_FLAG_FILE, CHUNK_FLAG_PACKED, CHUNK_FLAG_STREAM,
    CHUNK_FLAG_UNVERIFIED, CtrlMsg, Frame, IoMode,
};
use crate::transfer::{ProgressSink, ReceiverSink, SenderSource, TransferStats, write_plan_chunk};

/// Sends chunks over the control stream (TCP or SSH stdio) when `--tcp` or `--fallback` is active.
pub fn tcp_run_sender(
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    source: SenderSource<'_>,
    verify: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let total_chunks: u64 = match &source {
        SenderSource::Files { plan, .. } => plan.tasks.len() as u64,
        SenderSource::Bench { total_chunks, .. } => *total_chunks,
    };
    let total_bytes: u64 = match &source {
        SenderSource::Files { plan, .. } => plan.total_data_bytes,
        SenderSource::Bench { total_bytes, .. } => *total_bytes,
    };

    let mut file_cache: HashMap<u32, File> = HashMap::new();
    for cid in 0..total_chunks {
        if cancel.load(Ordering::Relaxed) {
            bail!("transfer cancelled by user");
        }
        let (flags, payload, logical_bytes) = match &source {
            SenderSource::Files {
                plan,
                local_paths,
                io_mode,
            } => match &plan.tasks[cid as usize] {
                ChunkTask::FileSlice {
                    file_id,
                    offset,
                    len,
                    ..
                } => {
                    if !file_cache.contains_key(file_id) {
                        if file_cache.len() > 128 {
                            file_cache.clear();
                        }
                        let p = local_paths
                            .get(file_id)
                            .with_context(|| format!("missing path for file_id={file_id}"))?;
                        file_cache.insert(*file_id, open_for_read(p, *io_mode)?);
                    }
                    let mut buf = vec![0u8; *len as usize];
                    pread_exact(file_cache.get(file_id).unwrap(), &mut buf, *offset)?;
                    (CHUNK_FLAG_FILE, buf, *len as u64)
                }
                ChunkTask::PackedBatch {
                    items,
                    wire_payload_len,
                    ..
                } => {
                    let mut buf = vec![0u8; *wire_payload_len as usize];
                    let mut pos = 0;
                    let mut dbytes = 0u64;
                    for &(fid, flen) in items {
                        let p = local_paths
                            .get(&fid)
                            .with_context(|| format!("missing path for packed file_id={fid}"))?;
                        buf[pos..pos + 4].copy_from_slice(&fid.to_le_bytes());
                        buf[pos + 4..pos + 8].copy_from_slice(&flen.to_le_bytes());
                        pos += PACKED_ITEM_HDR_LEN;
                        let f = open_for_read(p, IoMode::Buffered)?;
                        pread_exact(&f, &mut buf[pos..pos + flen as usize], 0)?;
                        pos += flen as usize;
                        dbytes += flen as u64;
                    }
                    (CHUNK_FLAG_PACKED, buf, dbytes)
                }
            },
            SenderSource::Bench {
                chunk_size,
                total_bytes,
                disk_file,
                ..
            } => {
                let off = cid * (*chunk_size as u64);
                let len = total_bytes.saturating_sub(off).min(*chunk_size as u64) as usize;
                let mut buf = vec![0u8; len];
                if let Some(f) = disk_file {
                    pread_exact(f, &mut buf, off)?;
                } else if len >= 8 {
                    let tag = cid.to_le_bytes();
                    buf[..8].copy_from_slice(&tag);
                }
                (CHUNK_FLAG_BENCH, buf, len as u64)
            }
        };

        let (eff_flags, xxh3) = if verify {
            (flags, xxh3_64(&payload))
        } else {
            (flags | CHUNK_FLAG_UNVERIFIED, 0)
        };
        writer.write_frame(&Frame::TcpChunk {
            chunk_id: cid,
            flags: eff_flags,
            xxh3,
            payload,
        })?;
        progress.add_bytes(logical_bytes);
    }

    match reader.read_frame()? {
        Frame::Done { .. } => {}
        Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
        other => bail!("expected Done after TCP transfer, got {other:?}"),
    }

    Ok(TransferStats {
        total_bytes,
        total_chunks,
        retransmits: 0,
        elapsed: t0.elapsed(),
        per_rail_bytes: vec![("tcp".to_string(), total_bytes)],
    })
}

/// Receives chunks over the control stream (TCP or SSH stdio).
pub fn tcp_run_receiver(
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    sink: ReceiverSink<'_>,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let total_chunks: u64 = match &sink {
        ReceiverSink::Files { plan, .. } => plan.tasks.len() as u64,
        ReceiverSink::Bench { total_chunks, .. } => *total_chunks,
    };
    let total_bytes: u64 = match &sink {
        ReceiverSink::Files { plan, .. } => plan.total_data_bytes,
        ReceiverSink::Bench { total_bytes, .. } => *total_bytes,
    };

    let open_files = Mutex::new(HashMap::new());
    for _ in 0..total_chunks {
        if cancel.load(Ordering::Relaxed) {
            bail!("transfer cancelled by user");
        }
        let (chunk_id, flags, xxh3, payload) = match reader.read_frame()? {
            Frame::TcpChunk {
                chunk_id,
                flags,
                xxh3,
                payload,
            } => (chunk_id, flags, xxh3, payload),
            Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
            other => bail!("expected TcpChunk, got {other:?}"),
        };

        if (flags & CHUNK_FLAG_UNVERIFIED) == 0 && xxh3_64(&payload) != xxh3 {
            bail!("XXH3 checksum mismatch on TCP chunk {chunk_id}");
        }

        let logical = match &sink {
            ReceiverSink::Files {
                entries,
                dest_paths,
                plan,
                io_mode,
                do_fsync,
            } => write_plan_chunk(
                &plan.tasks[chunk_id as usize],
                &payload,
                entries,
                dest_paths,
                &plan.large_file_chunks,
                *io_mode,
                *do_fsync,
                &open_files,
            )?,
            ReceiverSink::Bench {
                chunk_size,
                disk_file,
                ..
            } => {
                if let Some(f) = disk_file {
                    let off = chunk_id * (*chunk_size as u64);
                    pwrite_exact(f, &payload, off)?;
                }
                payload.len() as u64
            }
        };
        progress.add_bytes(logical);
    }

    writer.write_frame(&Frame::Done {
        total_bytes,
        retransmits: 0,
        elapsed_ns: t0.elapsed().as_nanos() as u64,
    })?;

    Ok(TransferStats {
        total_bytes,
        total_chunks,
        retransmits: 0,
        elapsed: t0.elapsed(),
        per_rail_bytes: vec![("tcp".to_string(), total_bytes)],
    })
}

pub fn tcp_run_stream_sender<R: Read>(
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    mut input: R,
    chunk_size: u32,
    verify: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let mut cid: u64 = 0;
    let mut total_bytes: u64 = 0;

    loop {
        if cancel.load(Ordering::Relaxed) {
            bail!("stream cancelled");
        }
        let mut buf = vec![0u8; chunk_size as usize];
        let mut filled = 0;
        let mut eof = false;
        while filled < buf.len() {
            let n = input.read(&mut buf[filled..])?;
            if n == 0 {
                eof = true;
                break;
            }
            filled += n;
        }
        buf.truncate(filled);
        if !buf.is_empty() {
            let (flags, xxh3) = if verify {
                (CHUNK_FLAG_STREAM, xxh3_64(&buf))
            } else {
                (CHUNK_FLAG_STREAM | CHUNK_FLAG_UNVERIFIED, 0)
            };
            let len = buf.len() as u64;
            writer.write_frame(&Frame::TcpChunk {
                chunk_id: cid,
                flags,
                xxh3,
                payload: buf,
            })?;
            cid += 1;
            total_bytes += len;
            progress.add_bytes(len);
        }
        if eof {
            break;
        }
    }

    writer.write_frame(&Frame::StreamEof {
        total_chunks: cid,
        total_bytes,
    })?;
    match reader.read_frame()? {
        Frame::Done { .. } => {}
        Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
        other => bail!("expected Done after TCP stream, got {other:?}"),
    }

    Ok(TransferStats {
        total_bytes,
        total_chunks: cid,
        retransmits: 0,
        elapsed: t0.elapsed(),
        per_rail_bytes: vec![("tcp".to_string(), total_bytes)],
    })
}

#[allow(clippy::too_many_arguments)]
pub fn tcp_run_stream_receiver(
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    dest_path: &Path,
    chunk_size: u32,
    io_mode: IoMode,
    do_fsync: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let (file, part_path) = create_part_file(dest_path, 0, io_mode)?;
    let mut total_bytes: u64 = 0;
    let mut total_chunks: u64 = 0;

    let res = (|| -> Result<()> {
        loop {
            if cancel.load(Ordering::Relaxed) {
                bail!("stream cancelled");
            }
            match reader.read_frame()? {
                Frame::TcpChunk {
                    chunk_id,
                    flags,
                    xxh3,
                    payload,
                } => {
                    if (flags & CHUNK_FLAG_UNVERIFIED) == 0 && xxh3_64(&payload) != xxh3 {
                        bail!("checksum mismatch on TCP stream chunk {chunk_id}");
                    }
                    let off = chunk_id * chunk_size as u64;
                    pwrite_exact(&file, &payload, off)?;
                    total_bytes += payload.len() as u64;
                    total_chunks += 1;
                    progress.add_bytes(payload.len() as u64);
                }
                Frame::StreamEof { .. } => break,
                Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
                other => bail!("unexpected frame in TCP stream: {other:?}"),
            }
        }
        Ok(())
    })();

    match res {
        Ok(()) => {
            finalize_part_file(file, &part_path, dest_path, 0o644, 0, 0, do_fsync)?;
            writer.write_frame(&Frame::Done {
                total_bytes,
                retransmits: 0,
                elapsed_ns: t0.elapsed().as_nanos() as u64,
            })?;
            Ok(TransferStats {
                total_bytes,
                total_chunks,
                retransmits: 0,
                elapsed: t0.elapsed(),
                per_rail_bytes: vec![("tcp".to_string(), total_bytes)],
            })
        }
        Err(e) => {
            drop(file);
            let _ = fs::remove_file(&part_path);
            Err(e)
        }
    }
}

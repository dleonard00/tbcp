use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use crossbeam_channel::{bounded, unbounded};
use xxhash_rust::xxh3::xxh3_64;

use crate::control::{ControlChannel, ControlReader, ControlWriter};
use crate::discover::DiscoveredRail;
use crate::io_engine::{
    create_part_file, finalize_part_file, open_for_read, pread_exact, pwrite_exact,
    set_mtime_path, write_small_file_atomic,
};
use crate::planner::{ChunkPlan, ChunkTask, PACKED_ITEM_HDR_LEN};
use crate::protocol::{
    CHUNK_FLAG_BENCH, CHUNK_FLAG_FILE, CHUNK_FLAG_PACKED, CHUNK_FLAG_STREAM,
    CHUNK_FLAG_UNVERIFIED, CHUNK_FOOTER_LEN, ChunkFooter, CtrlMsg, EntryKind, Frame, IoMode,
    ManifestEntry,
};
use crate::rdma::{RdmaRail, RdmaWc, RdmaWorkReq, TBCP_PAGE_ALIGN};

const SEND_WR_TAG: u64 = 1u64 << 63;
const RECV_WR_TAG: u64 = 1u64 << 62;
const SLOT_IDX_MASK: u64 = 0x0000_0000_FFFF_FFFF;

const NACK_SILENCE_MS: u64 = 150;
const STALL_ABORT_SECS: u64 = 30;
const ACK_BATCH_SIZE: u16 = 4;
const ACK_FLUSH_INTERVAL_MS: u64 = 1;

#[derive(Clone, Debug)]
pub struct TransferStats {
    pub total_bytes: u64,
    pub total_chunks: u64,
    pub retransmits: u64,
    pub elapsed: Duration,
    pub per_rail_bytes: Vec<(String, u64)>,
}

impl TransferStats {
    pub fn gb_per_sec(&self) -> f64 {
        let s = self.elapsed.as_secs_f64();
        if s <= 0.0 {
            0.0
        } else {
            (self.total_bytes as f64 / 1e9) / s
        }
    }
}

pub trait ProgressSink: Send + Sync {
    fn add_bytes(&self, n: u64);
    fn add_retransmit(&self, n: u64);
}

pub struct NoopProgress;
impl ProgressSink for NoopProgress {
    fn add_bytes(&self, _n: u64) {}
    fn add_retransmit(&self, _n: u64) {}
}

#[derive(Clone, Copy, Debug)]
pub struct RailSizing {
    pub chunk_size: u32,
    pub slot_bytes: u32,
    pub send_slots: u32,
    pub recv_slots: u32,
    /// Maximum WRs posted concurrently on hardware RQ/SQ (bounded by Apple's 4096-MTU-desc ring).
    pub hw_rq_depth: u32,
    pub max_wr: u32,
}

/// Computes safe chunk/slot/ring sizing respecting Apple's hardware `max_mr_size`, `max_msg_sz`,
/// and 4096-MTU-descriptor RQ/SQ ring ceiling.
pub fn compute_rail_sizing(
    requested_chunk: u32,
    requested_window: Option<u32>,
    rails: &[DiscoveredRail],
) -> RailSizing {
    let min_mr = rails
        .iter()
        .map(|r| r.max_mr_size)
        .filter(|&v| v > 0)
        .min()
        .unwrap_or(16_384_000);
    let min_msg = rails
        .iter()
        .map(|r| r.max_msg_sz as u64)
        .filter(|&v| v > 0)
        .min()
        .unwrap_or(16_777_216);

    // Apple thunderboltrdma uses a 4096-entry MTU (4 KiB) descriptor ring when max_wr=4095 (~16 MiB total).
    // Keep single WR <= 4 MiB so at least 3 WRs can be posted simultaneously, and <= max_mr_size.
    let hard_cap = min_mr
        .min(min_msg)
        .min(4 * 1024 * 1024 + TBCP_PAGE_ALIGN as u64)
        .saturating_sub(TBCP_PAGE_ALIGN as u64);
    let max_chunk = (hard_cap as usize)
        .saturating_sub(CHUNK_FOOTER_LEN)
        .max(64 * 1024);

    let mut chunk_size = (requested_chunk as usize).clamp(64 * 1024, max_chunk);
    // Align chunk_size down to 16 KiB boundary for optimal F_NOCACHE alignment.
    if chunk_size >= TBCP_PAGE_ALIGN {
        chunk_size = (chunk_size / TBCP_PAGE_ALIGN) * TBCP_PAGE_ALIGN;
    }
    let chunk_size = chunk_size as u32;
    let slot_bytes = chunk_size + CHUNK_FOOTER_LEN as u32;

    // Each WR consumes ceil(slot_bytes / 4096) descriptors out of the 4095-entry ring.
    let descs_per_wr = (slot_bytes as u64).div_ceil(4096).max(1);
    let max_hw_wrs = ((4095u64 / descs_per_wr).saturating_sub(1)).clamp(1, 64) as u32;

    let hw_rq_depth = requested_window
        .map(|w| (w + 1).clamp(2, max_hw_wrs))
        .unwrap_or(max_hw_wrs);
    // Allocate extra registered slots beyond hw_rq_depth so completed chunks can drain
    // to NVMe writer threads while fresh slots are immediately reposted to the RQ.
    let recv_slots = (hw_rq_depth * 2).clamp(hw_rq_depth + 4, 64);
    let send_slots = (hw_rq_depth + 8).clamp(8, 48);
    // Request full 4095-descriptor ring on Apple thunderboltrdma.
    let max_wr = 4095;

    RailSizing {
        chunk_size,
        slot_bytes,
        send_slots,
        recv_slots,
        hw_rq_depth,
        max_wr,
    }
}

fn rand_psn(salt: u32) -> u32 {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    (t ^ salt.wrapping_mul(0x9e37_79b9) ^ 0x2468a) & 0x00ff_ffff
}

/// Initiator opens & connects all data rails with remote peer.
pub fn open_rails_initiator(
    ch: &mut ControlChannel,
    discovered: &[DiscoveredRail],
    sizing: RailSizing,
    local_is_receiver: bool,
) -> Result<(Vec<Arc<RdmaRail>>, Vec<u32>)> {
    let remote_devs: Vec<(String, u16)> = discovered
        .iter()
        .map(|d| (d.remote_dev.clone(), d.remote_sgid))
        .collect();
    let remote_slots = if local_is_receiver {
        sizing.send_slots
    } else {
        sizing.recv_slots
    };
    let local_slots = if local_is_receiver {
        sizing.recv_slots
    } else {
        sizing.send_slots
    };

    ch.send_ctrl(&CtrlMsg::OpenRails {
        devices: remote_devs,
        num_slots: remote_slots,
        slot_bytes: sizing.slot_bytes,
        max_wr: sizing.max_wr,
        remote_is_receiver: !local_is_receiver,
    })?;

    let mut local_rails = Vec::with_capacity(discovered.len());
    let mut local_eps = Vec::with_capacity(discovered.len());
    for (i, d) in discovered.iter().enumerate() {
        let rail = RdmaRail::open(
            &d.local_dev,
            d.local_sgid,
            local_slots,
            sizing.slot_bytes,
            sizing.max_wr,
            sizing.max_wr,
            rand_psn(i as u32 + 101),
        )?;
        local_eps.push(rail.local);
        local_rails.push(Arc::new(rail));
    }

    let remote_eps = match ch.recv_ctrl()? {
        CtrlMsg::RailsReady { endpoints, .. } => endpoints,
        other => bail!("expected RailsReady, got {other:?}"),
    };
    if remote_eps.len() != local_rails.len() {
        bail!("mismatched endpoint count during rail setup");
    }

    // Connect INIT -> RTR -> RTS first, then pre-post `hw_rq_depth` recv slots (keeping the
    // rest in the spare pool so completed slots can be replaced on the RQ immediately).
    let mut local_initial_credits = Vec::with_capacity(local_rails.len());
    for (rail, rem_ep) in local_rails.iter().zip(remote_eps.iter()) {
        rail.connect(rem_ep)?;
        if local_is_receiver {
            let posted = prepost_initial_recv(rail, sizing.slot_bytes, sizing.hw_rq_depth)?;
            let headroom = if posted > 4 { 2 } else if posted > 2 { 1 } else { 0 };
            local_initial_credits.push(posted - headroom);
        }
    }

    ch.send_ctrl(&CtrlMsg::ConnectRails {
        endpoints: local_eps,
        initial_credits: local_initial_credits.clone(),
    })?;

    let remote_credits = match ch.recv_ctrl()? {
        CtrlMsg::RailsConnected { initial_credits } => initial_credits,
        other => bail!("expected RailsConnected, got {other:?}"),
    };

    let credits = if local_is_receiver {
        local_initial_credits
    } else {
        remote_credits
    };
    Ok((local_rails, credits))
}

/// Server-side handler for `OpenRails` + `ConnectRails`.
pub fn handle_open_rails_server(
    ch: &mut ControlChannel,
    devices: &[(String, u16)],
    num_slots: u32,
    slot_bytes: u32,
    max_wr: u32,
    remote_is_receiver: bool,
) -> Result<(Vec<Arc<RdmaRail>>, Vec<u32>)> {
    let mut rails = Vec::with_capacity(devices.len());
    let mut local_eps = Vec::with_capacity(devices.len());
    let mut stride = 0u32;

    for (i, (dev, sgid)) in devices.iter().enumerate() {
        let rail = RdmaRail::open(
            dev,
            *sgid,
            num_slots,
            slot_bytes,
            max_wr,
            max_wr,
            rand_psn(i as u32 + 501),
        )?;
        stride = rail.slot_stride;
        local_eps.push(rail.local);
        rails.push(Arc::new(rail));
    }

    ch.send_ctrl(&CtrlMsg::RailsReady {
        endpoints: local_eps,
        num_slots,
        slot_stride: stride,
    })?;

    let (peer_eps, peer_credits) = match ch.recv_ctrl()? {
        CtrlMsg::ConnectRails {
            endpoints,
            initial_credits,
        } => (endpoints, initial_credits),
        other => bail!("expected ConnectRails, got {other:?}"),
    };
    if peer_eps.len() != rails.len() {
        bail!("mismatched peer endpoint count");
    }

    let descs_per_wr = (slot_bytes as u64).div_ceil(4096).max(1);
    let hw_rq_depth = ((4095u64 / descs_per_wr).saturating_sub(1)).clamp(1, num_slots as u64) as u32;

    let mut local_recv_credits = Vec::with_capacity(rails.len());
    for (rail, ep) in rails.iter().zip(peer_eps.iter()) {
        rail.connect(ep)?;
        if remote_is_receiver {
            let posted = prepost_initial_recv(rail, slot_bytes, hw_rq_depth)?;
            let headroom = if posted > 4 { 2 } else if posted > 2 { 1 } else { 0 };
            local_recv_credits.push(posted - headroom);
        }
    }

    ch.send_ctrl(&CtrlMsg::RailsConnected {
        initial_credits: local_recv_credits.clone(),
    })?;

    let effective_credits = if remote_is_receiver {
        local_recv_credits
    } else {
        peer_credits
    };
    Ok((rails, effective_credits))
}

/// Posts `target_count` recv WRs onto `rail`'s hardware RQ (slots `0..posted`).
/// Remaining slots `posted..rail.num_slots` form the spare receiver buffer pool.
fn prepost_initial_recv(rail: &RdmaRail, recv_len: u32, target_count: u32) -> Result<u32> {
    let count = target_count.min(rail.num_slots).max(1);
    let reqs: Vec<RdmaWorkReq> = (0..count)
        .map(|slot_idx| RdmaWorkReq {
            slot_idx,
            length: recv_len,
            wr_id: RECV_WR_TAG | slot_idx as u64,
        })
        .collect();
    rail.post_recv_batch(&reqs)?;
    Ok(count)
}

/// Abstracts where sender chunk payload bytes come from (Disk plan vs RAM bench).
pub enum SenderSource<'a> {
    Files {
        plan: &'a ChunkPlan,
        local_paths: &'a HashMap<u32, PathBuf>,
        io_mode: IoMode,
    },
    Bench {
        total_chunks: u64,
        chunk_size: u32,
        total_bytes: u64,
        disk_file: Option<Arc<File>>,
    },
}

struct ReadJob {
    rail_idx: usize,
    slot_idx: u32,
    chunk_id: u64,
}

struct ReadySlot {
    rail_idx: usize,
    slot_idx: u32,
    wire_len: u32,
    logical_bytes: u64,
}

enum SenderCtrlEvent {
    AckCredit {
        rail_id: usize,
        credit_delta: u16,
        chunk_ids: Vec<u64>,
    },
    Nack {
        rail_id: u16,
        credit_delta: u16,
        chunk_ids: Vec<u64>,
    },
    Done {
        retransmits: u64,
    },
    RemoteError(String),
    Closed,
}

/// Pipelined multi-rail RDMA sender.
#[allow(clippy::too_many_arguments)]
pub fn rdma_run_sender(
    rails: &[Arc<RdmaRail>],
    initial_credits: &[u32],
    slot_wire_len: u32,
    reader: &mut ControlReader,
    writer: Option<&mut ControlWriter>,
    source: SenderSource<'_>,
    io_threads: usize,
    verify: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let total_chunks: u64 = match &source {
        SenderSource::Files { plan, .. } => plan.tasks.len() as u64,
        SenderSource::Bench { total_chunks, .. } => *total_chunks,
    };
    let total_bytes: u64 = match &source {
        SenderSource::Files { plan, .. } => plan.total_data_bytes,
        SenderSource::Bench { total_bytes, .. } => *total_bytes,
    };

    let t0 = Instant::now();
    if total_chunks == 0 {
        // Wait for receiver's Done confirmation.
        match reader.read_frame()? {
            Frame::Done { .. } => {}
            Frame::Json(CtrlMsg::Error { message }) => bail!("remote error: {message}"),
            other => bail!("expected Done for empty transfer, got {other:?}"),
        }
        return Ok(TransferStats {
            total_bytes: 0,
            total_chunks: 0,
            retransmits: 0,
            elapsed: t0.elapsed(),
            per_rail_bytes: rails.iter().map(|r| (r.dev_name.clone(), 0)).collect(),
        });
    }

    let n_rails = rails.len();
    let workers = io_threads.clamp(1, 16);
    let (ctrl_tx, ctrl_rx) = unbounded::<SenderCtrlEvent>();
    let (job_tx, job_rx) = bounded::<ReadJob>(n_rails * 64);
    let (ready_tx, ready_rx) = bounded::<ReadySlot>(n_rails * 64);
    let worker_err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    let abort_flag = AtomicBool::new(false);

    // Cache open read FDs per worker (or shared Arc<File> map for large files).
    let shared_files: Mutex<HashMap<u32, Arc<File>>> = Mutex::new(HashMap::new());
    let src_ref = &source;
    let err_ref = &worker_err;
    let abort_ref = &abort_flag;
    let files_ref = &shared_files;

    let mut per_rail_bytes = vec![0u64; n_rails];
    let mut retransmits: u64 = 0;

    std::thread::scope(|s| -> Result<()> {
        // 1. Control reader thread.
        s.spawn(|| {
            loop {
                match reader.read_frame() {
                    Ok(Frame::AckCredit {
                        rail_id,
                        credit_delta,
                        chunk_ids,
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::AckCredit {
                            rail_id: rail_id as usize,
                            credit_delta,
                            chunk_ids,
                        });
                    }
                    Ok(Frame::Nack {
                        rail_id,
                        credit_delta,
                        chunk_ids,
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Nack {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        });
                    }
                    Ok(Frame::Done {
                        retransmits, ..
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Done {
                            retransmits,
                        });
                        break;
                    }
                    Ok(Frame::Json(CtrlMsg::Error { message })) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::RemoteError(message));
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Closed);
                        break;
                    }
                }
            }
        });

        // 2. Reader + XXH3 hashing worker pool.
        for _ in 0..workers {
            let jrx = job_rx.clone();
            let rtx = ready_tx.clone();
            s.spawn(move || {
                while let Ok(job) = jrx.recv() {
                    if abort_ref.load(Ordering::Relaxed) || cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let rail = &rails[job.rail_idx];
                    let res = fill_send_slot(
                        rail,
                        job.rail_idx,
                        job.slot_idx,
                        job.chunk_id,
                        slot_wire_len,
                        src_ref,
                        files_ref,
                        verify,
                    );
                    match res {
                        Ok((wire_len, logical_bytes)) => {
                            if rtx
                                .send(ReadySlot {
                                    rail_idx: job.rail_idx,
                                    slot_idx: job.slot_idx,
                                    wire_len,
                                    logical_bytes,
                                })
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let mut g = err_ref.lock().unwrap();
                            if g.is_none() {
                                *g = Some(e);
                            }
                            abort_ref.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            });
        }
        drop(ready_tx);

        // 3. Dedicated RDMA polling & scheduling loop on current thread.
        let mut free_slots: Vec<VecDeque<u32>> = rails
            .iter()
            .map(|r| (0..r.num_slots).collect())
            .collect();
        let max_credits: Vec<u32> = initial_credits.to_vec();
        let mut credits: Vec<u32> = initial_credits.to_vec();

        let mut pending: VecDeque<u64> = (0..total_chunks).collect();
        let mut queued_or_acked = vec![0u8; total_chunks as usize]; // 0=pending, 1=in_flight, 2=acked
        let mut sent_on_rail = vec![0u16; total_chunks as usize];
        let mut acked_count: u64 = 0;
        let mut remote_done = false;
        let mut last_activity = Instant::now();
        let mut wcs = [RdmaWc::default(); 32];
        let mut batch_per_rail: Vec<Vec<RdmaWorkReq>> = (0..n_rails).map(|_| Vec::with_capacity(16)).collect();
        let mut rr_cursor: usize = 0;

        let run_res = (|| -> Result<()> {
            while !remote_done {
                if cancel.load(Ordering::Relaxed) {
                    bail!("transfer cancelled by user");
                }
                if abort_ref.load(Ordering::Acquire) {
                    if let Some(e) = err_ref.lock().unwrap().take() {
                        return Err(e);
                    }
                    bail!("sender worker aborted");
                }

                let mut did_work = false;

                // A. Drain control events (ACK/Credit/NACK/Done).
                while let Ok(ev) = ctrl_rx.try_recv() {
                    did_work = true;
                    last_activity = Instant::now();
                    match ev {
                        SenderCtrlEvent::AckCredit {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        } => {
                            if rail_id < n_rails {
                                credits[rail_id] =
                                    (credits[rail_id] + credit_delta as u32).min(max_credits[rail_id]);
                            }
                            for cid in chunk_ids {
                                let idx = cid as usize;
                                if idx < queued_or_acked.len() && queued_or_acked[idx] != 2 {
                                    queued_or_acked[idx] = 2;
                                    acked_count += 1;
                                    let b = chunk_logical_bytes(src_ref, cid);
                                    progress.add_bytes(b);
                                }
                            }
                        }
                        SenderCtrlEvent::Nack {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        } => {
                            if (rail_id as usize) < n_rails && credit_delta > 0 {
                                let r = rail_id as usize;
                                credits[r] = (credits[r] + credit_delta as u32).min(max_credits[r]);
                            }
                            for cid in chunk_ids {
                                let idx = cid as usize;
                                if idx < queued_or_acked.len() && queued_or_acked[idx] != 2 {
                                    if credit_delta == 0 {
                                        // Silent drop: original rail's recv WR was never consumed.
                                        let orig_r = sent_on_rail[idx] as usize;
                                        if orig_r < n_rails {
                                            credits[orig_r] =
                                                (credits[orig_r] + 1).min(max_credits[orig_r]);
                                        }
                                    }
                                    if queued_or_acked[idx] == 1 {
                                        queued_or_acked[idx] = 0;
                                        pending.push_front(cid);
                                        retransmits += 1;
                                        progress.add_retransmit(1);
                                    }
                                }
                            }
                        }
                        SenderCtrlEvent::Done {
                            retransmits: r_retx,
                            ..
                        } => {
                            retransmits = retransmits.max(r_retx);
                            remote_done = true;
                        }
                        SenderCtrlEvent::RemoteError(msg) => {
                            bail!("remote error: {msg}");
                        }
                        SenderCtrlEvent::Closed => {
                            if acked_count < total_chunks {
                                bail!("remote closed control channel before transfer completed ({acked_count}/{total_chunks} chunks acked)");
                            }
                            remote_done = true;
                        }
                    }
                }

                // B. Poll send CQs on all rails to recycle completed send slots.
                for r in 0..n_rails {
                    let n = rails[r].poll_cq(&mut wcs)?;
                    if n > 0 {
                        did_work = true;
                        last_activity = Instant::now();
                        for wc in &wcs[..n] {
                            if wc.status != 0 {
                                bail!(
                                    "RDMA send WC error on {}: status={} ({})",
                                    rails[r].dev_name,
                                    wc.status,
                                    crate::rdma::wc_status_str(wc.status)
                                );
                            }
                            let slot_idx = (wc.wr_id & SLOT_IDX_MASK) as u32;
                            free_slots[r].push_back(slot_idx);
                        }
                    }
                }

                // C. Post any reader-filled slots via batched RDMA doorbells.
                while let Ok(rs) = ready_rx.try_recv() {
                    did_work = true;
                    per_rail_bytes[rs.rail_idx] += rs.logical_bytes;
                    batch_per_rail[rs.rail_idx].push(RdmaWorkReq {
                        slot_idx: rs.slot_idx,
                        length: rs.wire_len,
                        wr_id: SEND_WR_TAG | rs.slot_idx as u64,
                    });
                }
                for r in 0..n_rails {
                    if !batch_per_rail[r].is_empty() {
                        rails[r].post_send_batch(&batch_per_rail[r])?;
                        batch_per_rail[r].clear();
                    }
                }

                // D. Schedule new read jobs onto rails with available credit & free send slot.
                while let Some(&cid) = pending.front() {
                    // Pick the rail with highest available credit (ties broken round-robin).
                    let mut best_r: Option<usize> = None;
                    let mut best_cred: u32 = 0;
                    for step in 0..n_rails {
                        let r = (rr_cursor + step) % n_rails;
                        if credits[r] > best_cred && !free_slots[r].is_empty() {
                            best_cred = credits[r];
                            best_r = Some(r);
                        }
                    }
                    let Some(r) = best_r else {
                        break;
                    };
                    pending.pop_front();
                    let idx = cid as usize;
                    if queued_or_acked[idx] == 2 {
                        continue;
                    }
                    let slot_idx = free_slots[r].pop_front().unwrap();
                    credits[r] -= 1;
                    queued_or_acked[idx] = 1;
                    sent_on_rail[idx] = r as u16;
                    rr_cursor = (r + 1) % n_rails;
                    if job_tx
                        .send(ReadJob {
                            rail_idx: r,
                            slot_idx,
                            chunk_id: cid,
                        })
                        .is_err()
                    {
                        bail!("reader worker pool exited unexpectedly");
                    }
                    did_work = true;
                }

                if !did_work {
                    if last_activity.elapsed() > Duration::from_secs(STALL_ABORT_SECS) {
                        bail!(
                            "transfer stalled for {STALL_ABORT_SECS}s ({acked_count}/{total_chunks} chunks acked)"
                        );
                    }
                    std::thread::sleep(Duration::from_micros(25));
                }
            }
            Ok(())
        })();

        abort_ref.store(true, Ordering::Release);
        drop(job_tx);
        if let Err(ref e) = run_res
            && let Some(w) = writer
        {
            let _ = w.write_ctrl(&CtrlMsg::Error {
                message: e.to_string(),
            });
        }
        run_res
    })?;

    Ok(TransferStats {
        total_bytes,
        total_chunks,
        retransmits,
        elapsed: t0.elapsed(),
        per_rail_bytes: rails
            .iter()
            .enumerate()
            .map(|(i, r)| (r.dev_name.clone(), per_rail_bytes[i]))
            .collect(),
    })
}

fn chunk_logical_bytes(src: &SenderSource<'_>, cid: u64) -> u64 {
    match src {
        SenderSource::Files { plan, .. } => plan.tasks[cid as usize].logical_data_bytes(),
        SenderSource::Bench {
            chunk_size,
            total_bytes,
            ..
        } => {
            let off = cid * (*chunk_size as u64);
            total_bytes.saturating_sub(off).min(*chunk_size as u64)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn fill_send_slot(
    rail: &RdmaRail,
    rail_idx: usize,
    slot_idx: u32,
    chunk_id: u64,
    slot_wire_len: u32,
    src: &SenderSource<'_>,
    shared_files: &Mutex<HashMap<u32, Arc<File>>>,
    verify: bool,
) -> Result<(u32, u64)> {
    let buf = unsafe { rail.slot_mut(slot_idx) };

    let (flags, payload_len, logical_bytes) = match src {
        SenderSource::Files {
            plan,
            local_paths,
            io_mode,
        } => match &plan.tasks[chunk_id as usize] {
            ChunkTask::FileSlice {
                file_id,
                offset,
                len,
                ..
            } => {
                let file = get_or_open_read_file(*file_id, local_paths, shared_files, *io_mode)?;
                pread_exact(&file, &mut buf[..*len as usize], *offset)?;
                (CHUNK_FLAG_FILE, *len, *len as u64)
            }
            ChunkTask::PackedBatch { items, .. } => {
                let mut pos: usize = 0;
                let mut data_bytes: u64 = 0;
                for &(fid, flen) in items {
                    let path = local_paths
                        .get(&fid)
                        .with_context(|| format!("missing source path for file_id={fid}"))?;
                    buf[pos..pos + 4].copy_from_slice(&fid.to_le_bytes());
                    buf[pos + 4..pos + 8].copy_from_slice(&flen.to_le_bytes());
                    pos += PACKED_ITEM_HDR_LEN;
                    let file = open_for_read(path, IoMode::Buffered)?;
                    pread_exact(&file, &mut buf[pos..pos + flen as usize], 0)?;
                    pos += flen as usize;
                    data_bytes += flen as u64;
                }
                (CHUNK_FLAG_PACKED, pos as u32, data_bytes)
            }
        },
        SenderSource::Bench {
            chunk_size,
            total_bytes,
            disk_file,
            ..
        } => {
            let off = chunk_id * (*chunk_size as u64);
            let len = total_bytes.saturating_sub(off).min(*chunk_size as u64) as u32;
            if let Some(f) = disk_file {
                pread_exact(f, &mut buf[..len as usize], off)?;
            } else {
                // Touch first & last cache lines so the pattern is non-trivial without wasting RAM BW.
                let tag = chunk_id.to_le_bytes();
                if len >= 8 {
                    buf[..8].copy_from_slice(&tag);
                    buf[len as usize - 8..len as usize].copy_from_slice(&tag);
                }
            }
            (CHUNK_FLAG_BENCH, len, len as u64)
        }
    };

    let (eff_flags, hash) = if verify {
        (flags, xxh3_64(&buf[..payload_len as usize]))
    } else {
        (flags | CHUNK_FLAG_UNVERIFIED, 0)
    };
    // Apple's thunderboltrdma driver leaks RQ descriptors when send_len < recv_len,
    // causing ENOMEM on subsequent ibv_post_recv calls. Always transmit exact fixed-size
    // `slot_wire_len` frames with ChunkFooter at the fixed end and `footer.payload_len`
    // recording the true byte count.
    let wire_len = slot_wire_len as usize;
    let payload_cap = wire_len - CHUNK_FOOTER_LEN;
    debug_assert!(payload_len as usize <= payload_cap);
    if (payload_len as usize) < payload_cap {
        buf[payload_len as usize..payload_cap].fill(0);
    }
    let footer = ChunkFooter::new(chunk_id, eff_flags, rail_idx as u16, payload_len, hash);
    footer.write_to(&mut buf[payload_cap..wire_len]);

    Ok((slot_wire_len, logical_bytes))
}

fn get_or_open_read_file(
    file_id: u32,
    local_paths: &HashMap<u32, PathBuf>,
    cache: &Mutex<HashMap<u32, Arc<File>>>,
    io_mode: IoMode,
) -> Result<Arc<File>> {
    {
        let g = cache.lock().unwrap();
        if let Some(f) = g.get(&file_id) {
            return Ok(Arc::clone(f));
        }
    }
    let path = local_paths
        .get(&file_id)
        .with_context(|| format!("missing source path for file_id={file_id}"))?;
    let f = Arc::new(open_for_read(path, io_mode)?);
    let mut g = cache.lock().unwrap();
    // Bound open FD cache cleanly for directories with many large files.
    if g.len() > 256 {
        g.clear();
    }
    Ok(Arc::clone(g.entry(file_id).or_insert(f)))
}

/// Abstracts where received chunks are written (Disk files vs RAM/Disk bench vs Stream file).
pub enum ReceiverSink<'a> {
    Files {
        entries: &'a HashMap<u32, ManifestEntry>,
        dest_paths: &'a HashMap<u32, PathBuf>,
        plan: &'a ChunkPlan,
        io_mode: IoMode,
        do_fsync: bool,
    },
    Bench {
        total_chunks: u64,
        chunk_size: u32,
        total_bytes: u64,
        disk_file: Option<Arc<File>>,
    },
}

struct RecvJob {
    rail_idx: usize,
    slot_idx: u32,
    byte_len: usize,
}

enum SlotWriteResult {
    Ok {
        chunk_id: u64,
        logical_bytes: u64,
    },
    BadChecksum(u64),
    CorruptHeader,
}

struct SlotDone {
    rail_idx: usize,
    slot_idx: u32,
    result: SlotWriteResult,
}

pub struct OpenDestFile {
    file: Option<File>,
    part_path: PathBuf,
    final_path: PathBuf,
    remaining_chunks: u32,
    mode: u32,
    mtime_sec: i64,
    mtime_nsec: i64,
}

/// Prepares directories, empty files, and symlinks on receiver before data transfer.
pub fn prepare_receiver_tree(
    entries: &[ManifestEntry],
    dest_paths: &HashMap<u32, PathBuf>,
    empty_file_ids: &[u32],
    do_fsync: bool,
) -> Result<()> {
    for e in entries {
        if e.kind == EntryKind::Dir
            && let Some(p) = dest_paths.get(&e.id)
        {
            fs::create_dir_all(p)
                .with_context(|| format!("failed creating dir {}", p.display()))?;
        }
    }
    let entry_map: HashMap<u32, &ManifestEntry> = entries.iter().map(|e| (e.id, e)).collect();
    for &fid in empty_file_ids {
        if let (Some(e), Some(p)) = (entry_map.get(&fid), dest_paths.get(&fid)) {
            write_small_file_atomic(p, &[], e.mode, e.mtime_sec, e.mtime_nsec, do_fsync)?;
        }
    }
    for e in entries {
        if e.kind == EntryKind::Symlink
            && let (Some(p), Some(target)) = (dest_paths.get(&e.id), &e.symlink_target)
        {
            if let Some(parent) = p.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)?;
            }
            let _ = fs::remove_file(p);
            symlink(target, p).with_context(|| {
                format!("failed creating symlink {} -> {target}", p.display())
            })?;
        }
    }
    Ok(())
}

/// Restores directory permissions & mtimes after all files are written (reverse depth order).
pub fn finalize_receiver_dirs(
    entries: &[ManifestEntry],
    dest_paths: &HashMap<u32, PathBuf>,
) {
    let mut dirs: Vec<(&ManifestEntry, &PathBuf)> = entries
        .iter()
        .filter(|e| e.kind == EntryKind::Dir)
        .filter_map(|e| dest_paths.get(&e.id).map(|p| (e, p)))
        .collect();
    dirs.sort_by_key(|b| std::cmp::Reverse(b.1.as_os_str().len()));
    for (e, p) in dirs {
        if e.mode != 0 {
            let _ = fs::set_permissions(p, fs::Permissions::from_mode(e.mode & 0o7777));
        }
        if e.mtime_sec != 0 || e.mtime_nsec != 0 {
            set_mtime_path(p, e.mtime_sec, e.mtime_nsec);
        }
    }
}

/// Pipelined multi-rail RDMA receiver.
pub fn rdma_run_receiver(
    rails: &[Arc<RdmaRail>],
    slot_recv_len: u32,
    writer: &mut ControlWriter,
    sink: ReceiverSink<'_>,
    io_threads: usize,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let total_chunks: u64 = match &sink {
        ReceiverSink::Files { plan, .. } => plan.tasks.len() as u64,
        ReceiverSink::Bench { total_chunks, .. } => *total_chunks,
    };
    let total_bytes: u64 = match &sink {
        ReceiverSink::Files { plan, .. } => plan.total_data_bytes,
        ReceiverSink::Bench { total_bytes, .. } => *total_bytes,
    };

    let t0 = Instant::now();
    if total_chunks == 0 {
        writer.write_frame(&Frame::Done {
            total_bytes: 0,
            retransmits: 0,
            elapsed_ns: t0.elapsed().as_nanos() as u64,
        })?;
        return Ok(TransferStats {
            total_bytes: 0,
            total_chunks: 0,
            retransmits: 0,
            elapsed: t0.elapsed(),
            per_rail_bytes: rails.iter().map(|r| (r.dev_name.clone(), 0)).collect(),
        });
    }

    let n_rails = rails.len();
    let workers = io_threads.clamp(1, 16);
    let (ctrl_tx, ctrl_rx) = unbounded::<Frame>();
    let (job_tx, job_rx) = bounded::<RecvJob>(n_rails * 64);
    let (done_tx, done_rx) = bounded::<SlotDone>(n_rails * 64);

    let open_files: Mutex<HashMap<u32, Arc<Mutex<OpenDestFile>>>> = Mutex::new(HashMap::new());
    let written_chunks: Mutex<Vec<bool>> = Mutex::new(vec![false; total_chunks as usize]);
    let worker_err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    let abort_flag = AtomicBool::new(false);

    let sink_ref = &sink;
    let files_ref = &open_files;
    let written_ref = &written_chunks;
    let err_ref = &worker_err;
    let abort_ref = &abort_flag;

    let mut per_rail_bytes = vec![0u64; n_rails];
    let mut retransmits: u64 = 0;

    std::thread::scope(|s| -> Result<()> {
        // 1. Dedicated control writer thread.
        s.spawn(move || {
            while let Ok(frame) = ctrl_rx.recv() {
                if writer.write_frame(&frame).is_err() {
                    break;
                }
            }
        });

        // 2. Parallel verification + disk writer worker pool.
        for _ in 0..workers {
            let jrx = job_rx.clone();
            let dtx = done_tx.clone();
            s.spawn(move || {
                while let Ok(job) = jrx.recv() {
                    if abort_ref.load(Ordering::Relaxed) || cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let rail = &rails[job.rail_idx];
                    let res = process_recv_slot(
                        rail,
                        job.slot_idx,
                        job.byte_len,
                        sink_ref,
                        files_ref,
                        written_ref,
                    );
                    match res {
                        Ok(swr) => {
                            if dtx
                                .send(SlotDone {
                                    rail_idx: job.rail_idx,
                                    slot_idx: job.slot_idx,
                                    result: swr,
                                })
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(e) => {
                            let mut g = err_ref.lock().unwrap();
                            if g.is_none() {
                                *g = Some(e);
                            }
                            abort_ref.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
            });
        }
        drop(done_tx);

        // 3. Dedicated RDMA CQ polling & flow-control loop.
        // Maintain a spare buffer pool (`posted_init..num_slots`) so when a chunk arrives
        // we immediately repost a spare slot to the RQ (< 1 us) while the received slot
        // drains to disk writer threads in parallel!
        let descs_per_wr = (slot_recv_len as u64).div_ceil(4096).max(1);
        let hw_rq_target: Vec<u32> = rails
            .iter()
            .map(|r| {
                ((4095u64 / descs_per_wr).saturating_sub(1))
                    .clamp(1, r.num_slots as u64) as u32
            })
            .collect();
        let mut spare_slots: Vec<VecDeque<u32>> = rails
            .iter()
            .enumerate()
            .map(|(i, r)| (hw_rq_target[i]..r.num_slots).collect())
            .collect();
        let mut rq_posted: Vec<u32> = hw_rq_target.clone();

        let mut received = vec![false; total_chunks as usize];
        let mut received_count: u64 = 0;
        let mut frontier: usize = 0;
        let mut ack_credits: Vec<u16> = vec![0; n_rails];
        let mut ack_cids: Vec<Vec<u64>> = (0..n_rails).map(|_| Vec::with_capacity(16)).collect();
        let mut repost_reqs: Vec<Vec<RdmaWorkReq>> = (0..n_rails).map(|_| Vec::with_capacity(16)).collect();
        let mut wcs = [RdmaWc::default(); 32];
        let mut last_ack_flush = Instant::now();
        let mut last_recv_time = Instant::now();
        let mut last_progress_time = Instant::now();

        let run_res = (|| -> Result<()> {
            while received_count < total_chunks {
                if cancel.load(Ordering::Relaxed) {
                    bail!("transfer cancelled by user");
                }
                if abort_ref.load(Ordering::Acquire) {
                    if let Some(e) = err_ref.lock().unwrap().take() {
                        return Err(e);
                    }
                    bail!("receiver writer aborted");
                }

                let mut did_work = false;

                // A. Drain writer completions: return slots to spare pool & refill RQ if below target.
                while let Ok(sd) = done_rx.try_recv() {
                    did_work = true;
                    let r = sd.rail_idx;
                    if rq_posted[r] < hw_rq_target[r] {
                        repost_reqs[r].push(RdmaWorkReq {
                            slot_idx: sd.slot_idx,
                            length: slot_recv_len,
                            wr_id: RECV_WR_TAG | sd.slot_idx as u64,
                        });
                        rq_posted[r] += 1;
                    } else {
                        spare_slots[r].push_back(sd.slot_idx);
                    }
                    match sd.result {
                        SlotWriteResult::Ok {
                            chunk_id,
                            logical_bytes,
                        } => {
                            let idx = chunk_id as usize;
                            if idx < received.len() && !received[idx] {
                                received[idx] = true;
                                received_count += 1;
                                per_rail_bytes[r] += logical_bytes;
                                progress.add_bytes(logical_bytes);
                                last_progress_time = Instant::now();
                                while frontier < received.len() && received[frontier] {
                                    frontier += 1;
                                }
                            }
                            // Credit already granted on immediate spare repost if rq stayed full,
                            // or granted now when writer returns the slot!
                            ack_cids[r].push(chunk_id);
                            ack_credits[r] += 1;
                        }
                        SlotWriteResult::BadChecksum(chunk_id) => {
                            retransmits += 1;
                            progress.add_retransmit(1);
                            let _ = ctrl_tx.send(Frame::Nack {
                                rail_id: r as u16,
                                credit_delta: 1,
                                chunk_ids: vec![chunk_id],
                            });
                        }
                        SlotWriteResult::CorruptHeader => {
                            retransmits += 1;
                            progress.add_retransmit(1);
                            ack_credits[r] += 1;
                        }
                    }
                }

                // Batch-repost returned recv slots per rail BEFORE sending credits!
                for r in 0..n_rails {
                    if !repost_reqs[r].is_empty() {
                        rails[r].post_recv_batch(&repost_reqs[r])?;
                        repost_reqs[r].clear();
                    }
                }

                // Flush batched ACK + credit grants.
                let flush_due = last_ack_flush.elapsed() >= Duration::from_millis(ACK_FLUSH_INTERVAL_MS);
                for r in 0..n_rails {
                    let batch_thresh = ACK_BATCH_SIZE.min((hw_rq_target[r] / 3).max(1) as u16);
                    if ack_credits[r] >= batch_thresh || (ack_credits[r] > 0 && flush_due) {
                        let delta = ack_credits[r];
                        ack_credits[r] = 0;
                        let cids = std::mem::take(&mut ack_cids[r]);
                        let _ = ctrl_tx.send(Frame::AckCredit {
                            rail_id: r as u16,
                            credit_delta: delta,
                            chunk_ids: cids,
                        });
                        last_ack_flush = Instant::now();
                    }
                }

                // B. Poll receive CQs across all rails.
                for r in 0..n_rails {
                    let n = rails[r].poll_cq(&mut wcs)?;
                    if n > 0 {
                        did_work = true;
                        last_recv_time = Instant::now();
                        for wc in &wcs[..n] {
                            let slot_idx = (wc.wr_id & SLOT_IDX_MASK) as u32;
                            rq_posted[r] = rq_posted[r].saturating_sub(1);
                            if wc.status != 0 || (wc.byte_len as usize) < CHUNK_FOOTER_LEN {
                                // Immediately repost broken recv WR and restore credit.
                                repost_reqs[r].push(RdmaWorkReq {
                                    slot_idx,
                                    length: slot_recv_len,
                                    wr_id: RECV_WR_TAG | slot_idx as u64,
                                });
                                rq_posted[r] += 1;
                                ack_credits[r] += 1;
                                retransmits += 1;
                                progress.add_retransmit(1);
                                continue;
                            }
                            // Immediately replace on RQ using a spare slot so RQ stays saturated!
                            if let Some(spare) = spare_slots[r].pop_front() {
                                repost_reqs[r].push(RdmaWorkReq {
                                    slot_idx: spare,
                                    length: slot_recv_len,
                                    wr_id: RECV_WR_TAG | spare as u64,
                                });
                                rq_posted[r] += 1;
                            }
                            if job_tx
                                .send(RecvJob {
                                    rail_idx: r,
                                    slot_idx,
                                    byte_len: wc.byte_len as usize,
                                })
                                .is_err()
                            {
                                bail!("writer worker pool exited unexpectedly");
                            }
                        }
                        if !repost_reqs[r].is_empty() {
                            rails[r].post_recv_batch(&repost_reqs[r])?;
                            repost_reqs[r].clear();
                        }
                    }
                }

                // C. Silent-drop NACK detector.
                if received_count < total_chunks
                    && last_recv_time.elapsed() >= Duration::from_millis(NACK_SILENCE_MS)
                {
                    let mut missing = Vec::with_capacity(16);
                    for (i, &got) in received.iter().enumerate().skip(frontier) {
                        if !got {
                            missing.push(i as u64);
                            if missing.len() >= 16 {
                                break;
                            }
                        }
                    }
                    if !missing.is_empty() {
                        retransmits += missing.len() as u64;
                        progress.add_retransmit(missing.len() as u64);
                        if ctrl_tx
                            .send(Frame::Nack {
                                rail_id: u16::MAX,
                                credit_delta: 0,
                                chunk_ids: missing,
                            })
                            .is_err()
                        {
                            bail!("control channel closed while waiting for sender");
                        }
                    }
                    last_recv_time = Instant::now();
                }

                if last_progress_time.elapsed() > Duration::from_secs(STALL_ABORT_SECS) {
                    bail!(
                        "receiver stalled for {STALL_ABORT_SECS}s ({received_count}/{total_chunks} chunks received)"
                    );
                }

                if !did_work {
                    std::thread::sleep(Duration::from_micros(25));
                }
            }

            // Flush any final ACKs + send Done.
            for r in 0..n_rails {
                if ack_credits[r] > 0 || !ack_cids[r].is_empty() {
                    let delta = ack_credits[r];
                    ack_credits[r] = 0;
                    let cids = std::mem::take(&mut ack_cids[r]);
                    let _ = ctrl_tx.send(Frame::AckCredit {
                        rail_id: r as u16,
                        credit_delta: delta,
                        chunk_ids: cids,
                    });
                }
            }
            let _ = ctrl_tx.send(Frame::Done {
                total_bytes,
                retransmits,
                elapsed_ns: t0.elapsed().as_nanos() as u64,
            });
            Ok(())
        })();

        abort_ref.store(true, Ordering::Release);
        drop(job_tx);
        drop(ctrl_tx);
        run_res
    })?;

    // Clean up any leftover partial files if something failed (already closed on success).
    let remaining = open_files.into_inner().unwrap();
    for (_, arc_f) in remaining {
        let mut st = arc_f.lock().unwrap();
        if st.file.take().is_some() {
            let _ = fs::remove_file(&st.part_path);
        }
    }

    Ok(TransferStats {
        total_bytes,
        total_chunks,
        retransmits,
        elapsed: t0.elapsed(),
        per_rail_bytes: rails
            .iter()
            .enumerate()
            .map(|(i, r)| (r.dev_name.clone(), per_rail_bytes[i]))
            .collect(),
    })
}

fn process_recv_slot(
    rail: &RdmaRail,
    slot_idx: u32,
    byte_len: usize,
    sink: &ReceiverSink<'_>,
    open_files: &Mutex<HashMap<u32, Arc<Mutex<OpenDestFile>>>>,
    written_chunks: &Mutex<Vec<bool>>,
) -> Result<SlotWriteResult> {
    let buf = unsafe { rail.slot_ref(slot_idx) };
    if byte_len < CHUNK_FOOTER_LEN || byte_len > buf.len() {
        return Ok(SlotWriteResult::CorruptHeader);
    }
    let payload_cap = byte_len - CHUNK_FOOTER_LEN;
    let Some(footer) = ChunkFooter::read_from(&buf[payload_cap..byte_len]) else {
        return Ok(SlotWriteResult::CorruptHeader);
    };
    let plen = footer.payload_len as usize;
    if plen > payload_cap {
        return Ok(SlotWriteResult::BadChecksum(footer.chunk_id));
    }
    let payload = &buf[..plen];
    if footer.is_verified() {
        let actual = xxh3_64(payload);
        if actual != footer.xxh3 {
            return Ok(SlotWriteResult::BadChecksum(footer.chunk_id));
        }
    }

    // Deduplicate retransmitted chunk if already written.
    {
        let mut w = written_chunks.lock().unwrap();
        let idx = footer.chunk_id as usize;
        if idx >= w.len() {
            return Ok(SlotWriteResult::CorruptHeader);
        }
        if w[idx] {
            return Ok(SlotWriteResult::Ok {
                chunk_id: footer.chunk_id,
                logical_bytes: 0,
            });
        }
        w[idx] = true;
    }

    let logical_bytes = match sink {
        ReceiverSink::Files {
            entries,
            dest_paths,
            plan,
            io_mode,
            do_fsync,
        } => {
            write_plan_chunk(
                &plan.tasks[footer.chunk_id as usize],
                payload,
                entries,
                dest_paths,
                &plan.large_file_chunks,
                *io_mode,
                *do_fsync,
                open_files,
            )?
        }
        ReceiverSink::Bench {
            chunk_size,
            disk_file,
            ..
        } => {
            if let Some(f) = disk_file {
                let off = footer.chunk_id * (*chunk_size as u64);
                pwrite_exact(f, payload, off)?;
            }
            payload.len() as u64
        }
    };

    Ok(SlotWriteResult::Ok {
        chunk_id: footer.chunk_id,
        logical_bytes,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn write_plan_chunk(
    task: &ChunkTask,
    payload: &[u8],
    entries: &HashMap<u32, ManifestEntry>,
    dest_paths: &HashMap<u32, PathBuf>,
    large_file_chunks: &HashMap<u32, u32>,
    io_mode: IoMode,
    do_fsync: bool,
    open_files: &Mutex<HashMap<u32, Arc<Mutex<OpenDestFile>>>>,
) -> Result<u64> {
    match task {
        ChunkTask::FileSlice {
            file_id,
            offset,
            len,
            ..
        } => {
            if payload.len() != *len as usize {
                bail!(
                    "chunk length mismatch for file_id={file_id}: expected {len}, got {}",
                    payload.len()
                );
            }
            let entry = entries
                .get(file_id)
                .with_context(|| format!("unknown file_id={file_id}"))?;
            let final_path = dest_paths
                .get(file_id)
                .with_context(|| format!("missing dest path for file_id={file_id}"))?;
            let total_file_chunks = *large_file_chunks.get(file_id).unwrap_or(&1);

            let arc_state = {
                let mut map = open_files.lock().unwrap();
                if let Some(existing) = map.get(file_id) {
                    Arc::clone(existing)
                } else {
                    let (file, part_path) = create_part_file(final_path, entry.size, io_mode)?;
                    let st = Arc::new(Mutex::new(OpenDestFile {
                        file: Some(file),
                        part_path,
                        final_path: final_path.clone(),
                        remaining_chunks: total_file_chunks,
                        mode: entry.mode,
                        mtime_sec: entry.mtime_sec,
                        mtime_nsec: entry.mtime_nsec,
                    }));
                    map.insert(*file_id, Arc::clone(&st));
                    st
                }
            };

            // POSIX pwrite on a raw fd is thread-safe, allowing multiple workers to write
            // distinct offsets of the same large file concurrently. The fd stays valid until
            // `remaining_chunks` reaches zero after all pwrite calls finish.
            let raw_fd = {
                let st = arc_state.lock().unwrap();
                st.file
                    .as_ref()
                    .context("destination file unexpectedly closed")?
                    .as_raw_fd()
            };
            pwrite_raw_fd(raw_fd, payload, *offset)
                .with_context(|| format!("pwrite failed for {}", final_path.display()))?;

            // Decrement remaining chunk counter; last writer atomically finalizes & renames!
            let finalize_opt = {
                let mut st = arc_state.lock().unwrap();
                st.remaining_chunks -= 1;
                if st.remaining_chunks == 0 {
                    let file = st.file.take();
                    Some((
                        file,
                        st.part_path.clone(),
                        st.final_path.clone(),
                        st.mode,
                        st.mtime_sec,
                        st.mtime_nsec,
                    ))
                } else {
                    None
                }
            };
            if let Some((Some(file), part_path, fpath, mode, m_sec, m_nsec)) = finalize_opt {
                open_files.lock().unwrap().remove(file_id);
                finalize_part_file(file, &part_path, &fpath, mode, m_sec, m_nsec, do_fsync)?;
            }
            Ok(payload.len() as u64)
        }
        ChunkTask::PackedBatch { items, .. } => {
            let mut pos: usize = 0;
            let mut data_bytes: u64 = 0;
            for &(fid, expected_len) in items {
                if pos + PACKED_ITEM_HDR_LEN > payload.len() {
                    bail!("truncated packed batch header");
                }
                let got_fid = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap());
                let got_len = u32::from_le_bytes(payload[pos + 4..pos + 8].try_into().unwrap());
                pos += PACKED_ITEM_HDR_LEN;
                if got_fid != fid || got_len != expected_len || pos + got_len as usize > payload.len() {
                    bail!("corrupted packed batch item for file_id={fid}");
                }
                let data = &payload[pos..pos + got_len as usize];
                pos += got_len as usize;
                let entry = entries
                    .get(&fid)
                    .with_context(|| format!("unknown packed file_id={fid}"))?;
                let final_path = dest_paths
                    .get(&fid)
                    .with_context(|| format!("missing dest path for packed file_id={fid}"))?;
                write_small_file_atomic(
                    final_path,
                    data,
                    entry.mode,
                    entry.mtime_sec,
                    entry.mtime_nsec,
                    do_fsync,
                )?;
                data_bytes += got_len as u64;
            }
            Ok(data_bytes)
        }
    }
}

fn pwrite_raw_fd(fd: libc::c_int, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        let n = unsafe {
            libc::pwrite(
                fd,
                buf.as_ptr() as *const libc::c_void,
                buf.len(),
                offset as libc::off_t,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "pwrite returned 0 bytes",
            ));
        }
        let n = n as usize;
        offset += n as u64;
        buf = &buf[n..];
    }
    Ok(())
}

/// Pipelined RDMA sender for stdin streaming (`tbcp - host:dest.tar`).
#[allow(clippy::too_many_arguments)]
pub fn rdma_run_stream_sender<R: Read>(
    rails: &[Arc<RdmaRail>],
    initial_credits: &[u32],
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    mut input: R,
    chunk_size: u32,
    verify: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let n_rails = rails.len();
    let (ctrl_tx, ctrl_rx) = unbounded::<SenderCtrlEvent>();
    let (eof_tx, eof_rx) = bounded::<Frame>(4);

    let mut per_rail_bytes = vec![0u64; n_rails];
    let mut retransmits: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_chunks: u64 = 0;

    std::thread::scope(|s| -> Result<()> {
        s.spawn(|| {
            loop {
                match reader.read_frame() {
                    Ok(Frame::AckCredit {
                        rail_id,
                        credit_delta,
                        chunk_ids,
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::AckCredit {
                            rail_id: rail_id as usize,
                            credit_delta,
                            chunk_ids,
                        });
                    }
                    Ok(Frame::Nack {
                        rail_id,
                        credit_delta,
                        chunk_ids,
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Nack {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        });
                    }
                    Ok(Frame::Done {
                        retransmits, ..
                    }) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Done {
                            retransmits,
                        });
                        break;
                    }
                    Ok(Frame::Json(CtrlMsg::Error { message })) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::RemoteError(message));
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        let _ = ctrl_tx.send(SenderCtrlEvent::Closed);
                        break;
                    }
                }
            }
        });

        s.spawn(move || {
            while let Ok(f) = eof_rx.recv() {
                if writer.write_frame(&f).is_err() {
                    break;
                }
            }
        });

        let mut free_slots: Vec<VecDeque<u32>> = rails
            .iter()
            .map(|r| (0..r.num_slots).collect())
            .collect();
        let max_credits: Vec<u32> = initial_credits.to_vec();
        let mut credits: Vec<u32> = initial_credits.to_vec();
        let mut unacked_bufs: HashMap<u64, (usize, Vec<u8>)> = HashMap::new();
        let mut resend_queue: VecDeque<u64> = VecDeque::new();
        let mut next_cid: u64 = 0;
        let mut eof_reached = false;
        let mut remote_done = false;
        let mut wcs = [RdmaWc::default(); 32];
        let mut rr: usize = 0;
        let mut last_activity = Instant::now();

        let res = (|| -> Result<()> {
            while !remote_done {
                if cancel.load(Ordering::Relaxed) {
                    bail!("transfer cancelled by user");
                }
                let mut did_work = false;

                while let Ok(ev) = ctrl_rx.try_recv() {
                    did_work = true;
                    last_activity = Instant::now();
                    match ev {
                        SenderCtrlEvent::AckCredit {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        } => {
                            if rail_id < n_rails {
                                credits[rail_id] = (credits[rail_id] + credit_delta as u32)
                                    .min(max_credits[rail_id]);
                            }
                            for cid in chunk_ids {
                                if let Some((_, data)) = unacked_bufs.remove(&cid) {
                                    progress.add_bytes(data.len() as u64);
                                }
                            }
                        }
                        SenderCtrlEvent::Nack {
                            rail_id,
                            credit_delta,
                            chunk_ids,
                        } => {
                            if (rail_id as usize) < n_rails && credit_delta > 0 {
                                let r = rail_id as usize;
                                credits[r] = (credits[r] + credit_delta as u32).min(max_credits[r]);
                            }
                            for cid in chunk_ids {
                                if let Some((orig_r, _)) = unacked_bufs.get(&cid) {
                                    if credit_delta == 0 && *orig_r < n_rails {
                                        credits[*orig_r] =
                                            (credits[*orig_r] + 1).min(max_credits[*orig_r]);
                                    }
                                    resend_queue.push_back(cid);
                                    retransmits += 1;
                                    progress.add_retransmit(1);
                                }
                            }
                        }
                        SenderCtrlEvent::Done {
                            retransmits: r_retx,
                            ..
                        } => {
                            retransmits = retransmits.max(r_retx);
                            remote_done = true;
                        }
                        SenderCtrlEvent::RemoteError(m) => bail!("remote error: {m}"),
                        SenderCtrlEvent::Closed => {
                            if !eof_reached || !unacked_bufs.is_empty() {
                                bail!("remote closed stream before EOF ack");
                            }
                            remote_done = true;
                        }
                    }
                }

                for r in 0..n_rails {
                    let n = rails[r].poll_cq(&mut wcs)?;
                    if n > 0 {
                        did_work = true;
                        last_activity = Instant::now();
                        for wc in &wcs[..n] {
                            if wc.status != 0 {
                                bail!("RDMA stream send WC error: {}", crate::rdma::wc_status_str(wc.status));
                            }
                            free_slots[r].push_back((wc.wr_id & SLOT_IDX_MASK) as u32);
                        }
                    }
                }

                // First handle resends, then read new stdin blocks.
                loop {
                    let mut best_r = None;
                    let mut best_c = 0;
                    for step in 0..n_rails {
                        let r = (rr + step) % n_rails;
                        if credits[r] > best_c && !free_slots[r].is_empty() {
                            best_c = credits[r];
                            best_r = Some(r);
                        }
                    }
                    let Some(r) = best_r else { break };

                    if let Some(cid) = resend_queue.pop_front()
                        && let Some((orig_r, data)) = unacked_bufs.get_mut(&cid)
                    {
                        *orig_r = r;
                        let slot_idx = free_slots[r].pop_front().unwrap();
                        credits[r] -= 1;
                        rr = (r + 1) % n_rails;
                        post_stream_chunk(&rails[r], r, slot_idx, cid, data, chunk_size, verify)?;
                        did_work = true;
                        continue;
                    }

                    if eof_reached {
                        break;
                    }

                    let mut data = vec![0u8; chunk_size as usize];
                    let mut filled = 0;
                    while filled < data.len() {
                        let n = input.read(&mut data[filled..])?;
                        if n == 0 {
                            eof_reached = true;
                            break;
                        }
                        filled += n;
                    }
                    data.truncate(filled);

                    if !data.is_empty() {
                        let cid = next_cid;
                        next_cid += 1;
                        total_chunks = next_cid;
                        total_bytes += data.len() as u64;
                        per_rail_bytes[r] += data.len() as u64;
                        let slot_idx = free_slots[r].pop_front().unwrap();
                        credits[r] -= 1;
                        rr = (r + 1) % n_rails;
                        post_stream_chunk(&rails[r], r, slot_idx, cid, &data, chunk_size, verify)?;
                        unacked_bufs.insert(cid, (r, data));
                        did_work = true;
                    }

                    if eof_reached {
                        let _ = eof_tx.send(Frame::StreamEof {
                            total_chunks,
                            total_bytes,
                        });
                        break;
                    }
                }

                if !did_work {
                    if last_activity.elapsed() > Duration::from_secs(STALL_ABORT_SECS) {
                        bail!("stream sender stalled for {STALL_ABORT_SECS}s");
                    }
                    std::thread::sleep(Duration::from_micros(25));
                }
            }
            Ok(())
        })();

        drop(eof_tx);
        res
    })?;

    Ok(TransferStats {
        total_bytes,
        total_chunks,
        retransmits,
        elapsed: t0.elapsed(),
        per_rail_bytes: rails
            .iter()
            .enumerate()
            .map(|(i, r)| (r.dev_name.clone(), per_rail_bytes[i]))
            .collect(),
    })
}

fn post_stream_chunk(
    rail: &RdmaRail,
    rail_idx: usize,
    slot_idx: u32,
    chunk_id: u64,
    data: &[u8],
    chunk_size: u32,
    verify: bool,
) -> Result<()> {
    let buf = unsafe { rail.slot_mut(slot_idx) };
    let cap = chunk_size as usize;
    buf[..data.len()].copy_from_slice(data);
    if data.len() < cap {
        buf[data.len()..cap].fill(0);
    }
    let (flags, hash) = if verify {
        (CHUNK_FLAG_STREAM, xxh3_64(data))
    } else {
        (CHUNK_FLAG_STREAM | CHUNK_FLAG_UNVERIFIED, 0)
    };
    let footer = ChunkFooter::new(chunk_id, flags, rail_idx as u16, data.len() as u32, hash);
    footer.write_to(&mut buf[cap..cap + CHUNK_FOOTER_LEN]);
    rail.post_send_batch(&[RdmaWorkReq {
        slot_idx,
        length: (cap + CHUNK_FOOTER_LEN) as u32,
        wr_id: SEND_WR_TAG | slot_idx as u64,
    }])
}

/// Pipelined RDMA receiver for stdin streaming (`tbcp - host:dest.tar`).
#[allow(clippy::too_many_arguments)]
pub fn rdma_run_stream_receiver(
    rails: &[Arc<RdmaRail>],
    slot_recv_len: u32,
    chunk_size: u32,
    reader: &mut ControlReader,
    writer: &mut ControlWriter,
    dest_path: &Path,
    io_mode: IoMode,
    do_fsync: bool,
    progress: &dyn ProgressSink,
    cancel: &AtomicBool,
) -> Result<TransferStats> {
    let t0 = Instant::now();
    let (file, part_path) = create_part_file(dest_path, 0, io_mode)?;
    let n_rails = rails.len();
    let (eof_tx, eof_rx) = unbounded::<(u64, u64)>();
    let (ctrl_tx, ctrl_rx) = unbounded::<Frame>();
    let mut per_rail_bytes = vec![0u64; n_rails];
    let mut retransmits: u64 = 0;

    let res = std::thread::scope(|s| -> Result<(u64, u64)> {
        s.spawn(|| {
            while let Ok(frame) = reader.read_frame() {
                if let Frame::StreamEof {
                    total_chunks,
                    total_bytes,
                } = frame
                {
                    let _ = eof_tx.send((total_chunks, total_bytes));
                    break;
                }
            }
        });

        s.spawn(move || {
            while let Ok(frame) = ctrl_rx.recv() {
                if writer.write_frame(&frame).is_err() {
                    break;
                }
            }
        });

        let mut received: HashSet<u64> = HashSet::new();
        let mut expected_eof: Option<(u64, u64)> = None;
        let mut total_written: u64 = 0;
        let mut ack_credits: Vec<u16> = vec![0; n_rails];
        let mut ack_cids: Vec<Vec<u64>> = (0..n_rails).map(|_| Vec::new()).collect();
        let mut wcs = [RdmaWc::default(); 32];
        let mut last_ack_flush = Instant::now();
        let mut last_recv = Instant::now();
        let mut last_progress = Instant::now();

        loop {
            if cancel.load(Ordering::Relaxed) {
                bail!("stream receiver cancelled");
            }
            if let Ok(eof) = eof_rx.try_recv() {
                expected_eof = Some(eof);
            }
            if let Some((exp_chunks, exp_bytes)) = expected_eof
                && received.len() as u64 >= exp_chunks
            {
                let _ = ctrl_tx.send(Frame::Done {
                    total_bytes: exp_bytes,
                    retransmits,
                    elapsed_ns: t0.elapsed().as_nanos() as u64,
                });
                drop(ctrl_tx);
                return Ok((exp_chunks, exp_bytes));
            }

            let mut did_work = false;
            for r in 0..n_rails {
                let n = rails[r].poll_cq(&mut wcs)?;
                if n > 0 {
                    did_work = true;
                    last_recv = Instant::now();
                    let mut repost = Vec::with_capacity(n);
                    for wc in &wcs[..n] {
                        let slot_idx = (wc.wr_id & SLOT_IDX_MASK) as u32;
                        if wc.status == 0 && (wc.byte_len as usize) >= CHUNK_FOOTER_LEN {
                            let buf = unsafe { rails[r].slot_ref(slot_idx) };
                            let cap = wc.byte_len as usize - CHUNK_FOOTER_LEN;
                            if let Some(footer) = ChunkFooter::read_from(&buf[cap..wc.byte_len as usize]) {
                                let plen = footer.payload_len as usize;
                                let ok = plen <= cap
                                    && (!footer.is_verified() || xxh3_64(&buf[..plen]) == footer.xxh3);
                                if ok {
                                    if received.insert(footer.chunk_id) {
                                        let off = footer.chunk_id * chunk_size as u64;
                                        pwrite_exact(&file, &buf[..plen], off)?;
                                        total_written += plen as u64;
                                        per_rail_bytes[r] += plen as u64;
                                        progress.add_bytes(plen as u64);
                                        last_progress = Instant::now();
                                    }
                                    ack_credits[r] += 1;
                                    ack_cids[r].push(footer.chunk_id);
                                } else {
                                    retransmits += 1;
                                    let _ = ctrl_tx.send(Frame::Nack {
                                        rail_id: r as u16,
                                        credit_delta: 1,
                                        chunk_ids: vec![footer.chunk_id],
                                    });
                                }
                            } else {
                                ack_credits[r] += 1;
                            }
                        } else {
                            ack_credits[r] += 1;
                        }
                        repost.push(RdmaWorkReq {
                            slot_idx,
                            length: slot_recv_len,
                            wr_id: RECV_WR_TAG | slot_idx as u64,
                        });
                    }
                    rails[r].post_recv_batch(&repost)?;
                }
            }

            let flush_due = last_ack_flush.elapsed() >= Duration::from_millis(ACK_FLUSH_INTERVAL_MS);
            for r in 0..n_rails {
                if ack_credits[r] >= ACK_BATCH_SIZE || (ack_credits[r] > 0 && flush_due) {
                    let delta = ack_credits[r];
                    ack_credits[r] = 0;
                    let cids = std::mem::take(&mut ack_cids[r]);
                    let _ = ctrl_tx.send(Frame::AckCredit {
                        rail_id: r as u16,
                        credit_delta: delta,
                        chunk_ids: cids,
                    });
                    last_ack_flush = Instant::now();
                }
            }

            if let Some((exp_chunks, _)) = expected_eof
                && (received.len() as u64) < exp_chunks
                && last_recv.elapsed() >= Duration::from_millis(NACK_SILENCE_MS)
            {
                let missing: Vec<u64> = (0..exp_chunks)
                    .filter(|c| !received.contains(c))
                    .take(16)
                    .collect();
                if !missing.is_empty() {
                    retransmits += missing.len() as u64;
                    let _ = ctrl_tx.send(Frame::Nack {
                        rail_id: u16::MAX,
                        credit_delta: 0,
                        chunk_ids: missing,
                    });
                }
                last_recv = Instant::now();
            }

            if !did_work {
                if last_progress.elapsed() > Duration::from_secs(STALL_ABORT_SECS) {
                    bail!("stream receiver stalled after {total_written} bytes");
                }
                std::thread::sleep(Duration::from_micros(25));
            }
        }
    });

    match res {
        Ok((total_chunks, total_bytes)) => {
            finalize_part_file(file, &part_path, dest_path, 0o644, 0, 0, do_fsync)?;
            Ok(TransferStats {
                total_bytes,
                total_chunks,
                retransmits,
                elapsed: t0.elapsed(),
                per_rail_bytes: rails
                    .iter()
                    .enumerate()
                    .map(|(i, r)| (r.dev_name.clone(), per_rail_bytes[i]))
                    .collect(),
            })
        }
        Err(e) => {
            drop(file);
            let _ = fs::remove_file(&part_path);
            Err(e)
        }
    }
}

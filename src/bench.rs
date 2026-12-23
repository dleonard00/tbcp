use std::fs;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use anyhow::{Result, bail};
use serde::Serialize;

use crate::cli::BenchArgs;
use crate::io_engine::{create_part_file, open_for_read, pread_exact, pwrite_exact};
use crate::protocol::{BenchKind, CtrlMsg, IoMode, TransportKind};
use crate::session::{
    connect_initiator, create_bench_source_file, exchange_hello_initiator, negotiate_transport,
};
use crate::tcp_fallback::tcp_run_sender;
use crate::transfer::{
    SenderSource, compute_rail_sizing, open_rails_initiator, rdma_run_sender,
};
use crate::ui::{BarProgress, format_bytes, parse_size};

#[derive(Serialize)]
struct BenchPhaseResult {
    name: String,
    transport: String,
    bytes: u64,
    chunk_bytes: u32,
    rails: usize,
    elapsed_secs: f64,
    gb_per_sec: f64,
    retransmits: u64,
    per_rail_gbps: Vec<(String, f64)>,
}

#[derive(Serialize)]
struct LocalIoBenchResult {
    mode: String,
    bytes: u64,
    chunk_bytes: u32,
    threads: usize,
    write_gb_per_sec: f64,
    read_gb_per_sec: f64,
}

pub fn run_bench(args: &BenchArgs, cancel: &AtomicBool) -> Result<()> {
    let total_bytes = parse_size(&args.size)?;
    let requested_chunk = parse_size(&args.chunk_size)? as u32;
    if total_bytes < 1024 * 1024 {
        bail!("--size must be at least 1M");
    }

    if args.local {
        return run_local_ssd_bench(total_bytes, requested_chunk, args.io_threads, args.json);
    }

    if args.host.is_none() && args.conn.connect.is_none() {
        bail!("specify a remote host (`tbcp bench <host>`), `--connect <addr>`, or `--local`");
    }

    let mut ch = connect_initiator(args.host.as_deref(), &args.conn, args.verbose)?;
    let (local_hello, remote_hello) = exchange_hello_initiator(&mut ch)?;
    let host_hint = args
        .host
        .as_deref()
        .or(args.conn.connect.as_deref())
        .unwrap_or("<host>");

    let (transport, discovered) = negotiate_transport(
        &mut ch,
        &local_hello,
        &remote_hello,
        &args.conn,
        false,
        false,
        host_hint,
        args.verbose,
    )?;
    if transport != TransportKind::Rdma || discovered.is_empty() {
        bail!("no RDMA link available for benchmark");
    }

    let sizing = compute_rail_sizing(requested_chunk, args.window, &discovered);
    let io_mode: IoMode = args.io.into();
    let verify = !args.no_verify;

    if !args.json {
        eprintln!(
            "tbcp bench: {} -> {} | {} RDMA rail(s) | chunk {} | payload {}",
            local_hello.hostname,
            remote_hello.hostname,
            discovered.len(),
            format_bytes(sizing.chunk_size as u64),
            format_bytes(total_bytes),
        );
        for d in &discovered {
            eprintln!(
                "  link: {} ({}) <-> {} ({}) | {:.0} Gbps | probe RTT {} us",
                d.local_dev, d.local_addr, d.remote_dev, d.remote_addr, d.speed_gbps, d.rtt_us
            );
        }
        eprintln!();
    }

    let mut results = Vec::new();

    // Phase 1: RDMA RAM-to-RAM
    let (rails, credits) = open_rails_initiator(&mut ch, &discovered, sizing, false)?;
    let total_chunks = total_bytes.div_ceil(sizing.chunk_size as u64);
    ch.send_ctrl(&CtrlMsg::BenchInit {
        kind: BenchKind::Ram,
        transport: TransportKind::Rdma,
        total_bytes,
        chunk_size: sizing.chunk_size,
        io_mode,
        io_threads: args.io_threads as u32,
        verify,
    })?;
    match ch.recv_ctrl()? {
        CtrlMsg::BenchReady => {}
        other => bail!("expected BenchReady, got {other:?}"),
    }

    let bar = BarProgress::new(
        total_bytes,
        format!("RDMA RAM x{}", rails.len()),
        args.json,
    );
    let ram_stats = rdma_run_sender(
        &rails,
        &credits,
        sizing.slot_bytes,
        &mut ch.reader,
        Some(&mut ch.writer),
        SenderSource::Bench {
            total_chunks,
            chunk_size: sizing.chunk_size,
            total_bytes,
            disk_file: None,
        },
        args.io_threads,
        verify,
        &bar,
        cancel,
    )?;
    bar.finish();
    let ram_res = to_phase_result("rdma_ram_to_ram", "rdma", sizing.chunk_size, rails.len(), &ram_stats);
    if !args.json {
        print_phase(&ram_res);
    }
    results.push(ram_res);

    // Phase 2 (optional): RDMA Disk-to-Disk
    if args.disk {
        if !args.json {
            eprintln!("Preparing {} source bench file...", format_bytes(total_bytes));
        }
        let (src_file, src_part) = create_bench_source_file(total_bytes, io_mode)?;
        // Re-open fresh rails for clean credit/WR state on phase 2.
        drop(rails);
        let (rails2, credits2) = open_rails_initiator(&mut ch, &discovered, sizing, false)?;

        ch.send_ctrl(&CtrlMsg::BenchInit {
            kind: BenchKind::Disk,
            transport: TransportKind::Rdma,
            total_bytes,
            chunk_size: sizing.chunk_size,
            io_mode,
            io_threads: args.io_threads as u32,
            verify,
        })?;
        match ch.recv_ctrl()? {
            CtrlMsg::BenchReady => {}
            other => {
                drop(src_file);
                let _ = fs::remove_file(&src_part);
                bail!("expected BenchReady (disk), got {other:?}");
            }
        }

        let bar2 = BarProgress::new(
            total_bytes,
            format!("RDMA Disk x{}", rails2.len()),
            args.json,
        );
        let disk_stats = rdma_run_sender(
            &rails2,
            &credits2,
            sizing.slot_bytes,
            &mut ch.reader,
            Some(&mut ch.writer),
            SenderSource::Bench {
                total_chunks,
                chunk_size: sizing.chunk_size,
                total_bytes,
                disk_file: Some(Arc::clone(&src_file)),
            },
            args.io_threads,
            verify,
            &bar2,
            cancel,
        )?;
        bar2.finish();
        drop(src_file);
        let _ = fs::remove_file(&src_part);
        drop(rails2);

        let disk_res = to_phase_result("rdma_disk_to_disk", "rdma", sizing.chunk_size, discovered.len(), &disk_stats);
        if !args.json {
            print_phase(&disk_res);
        }
        results.push(disk_res);
    } else {
        drop(rails);
    }

    // Phase 3 (optional): TCP control-channel comparison (capped to 1 GiB so 1GbE doesn't stall for minutes)
    if args.compare_tcp {
        let tcp_bytes = total_bytes.min(1024 * 1024 * 1024);
        let tcp_chunks = tcp_bytes.div_ceil(sizing.chunk_size as u64);
        ch.send_ctrl(&CtrlMsg::BenchInit {
            kind: BenchKind::Ram,
            transport: TransportKind::Tcp,
            total_bytes: tcp_bytes,
            chunk_size: sizing.chunk_size,
            io_mode,
            io_threads: args.io_threads as u32,
            verify,
        })?;
        match ch.recv_ctrl()? {
            CtrlMsg::BenchReady => {}
            other => bail!("expected BenchReady (tcp), got {other:?}"),
        }
        let bar3 = BarProgress::new(tcp_bytes, "TCP RAM".to_string(), args.json);
        let tcp_stats = tcp_run_sender(
            &mut ch.reader,
            &mut ch.writer,
            SenderSource::Bench {
                total_chunks: tcp_chunks,
                chunk_size: sizing.chunk_size,
                total_bytes: tcp_bytes,
                disk_file: None,
            },
            verify,
            &bar3,
            cancel,
        )?;
        bar3.finish();
        let tcp_res = to_phase_result("tcp_ram_to_ram", "tcp", sizing.chunk_size, 1, &tcp_stats);
        if !args.json {
            print_phase(&tcp_res);
            if tcp_res.gb_per_sec > 0.0 {
                let speedup = results[0].gb_per_sec / tcp_res.gb_per_sec;
                eprintln!("\nSpeedup (RDMA RAM vs TCP): {:.1}x", speedup);
            }
        }
        results.push(tcp_res);
    }

    let _ = ch.send_ctrl(&CtrlMsg::DoctorDone);

    if args.json {
        println!("{}", serde_json::to_string_pretty(&results)?);
    }
    Ok(())
}

fn to_phase_result(
    name: &str,
    transport: &str,
    chunk_bytes: u32,
    rails: usize,
    stats: &crate::transfer::TransferStats,
) -> BenchPhaseResult {
    let s = stats.elapsed.as_secs_f64();
    let per_rail_gbps = stats
        .per_rail_bytes
        .iter()
        .map(|(dev, b)| (dev.clone(), if s > 0.0 { (*b as f64 / 1e9) / s } else { 0.0 }))
        .collect();
    BenchPhaseResult {
        name: name.to_string(),
        transport: transport.to_string(),
        bytes: stats.total_bytes,
        chunk_bytes,
        rails,
        elapsed_secs: s,
        gb_per_sec: stats.gb_per_sec(),
        retransmits: stats.retransmits,
        per_rail_gbps,
    }
}

fn print_phase(r: &BenchPhaseResult) {
    let rail_breakdown: Vec<String> = r
        .per_rail_gbps
        .iter()
        .map(|(d, g)| format!("{d}: {g:.2} GB/s"))
        .collect();
    eprintln!(
        "{:<18} {:>6.2} GB/s  ({} in {:.2}s, retx={})  [{}]",
        r.name,
        r.gb_per_sec,
        format_bytes(r.bytes),
        r.elapsed_secs,
        r.retransmits,
        rail_breakdown.join(", ")
    );
}

fn run_local_ssd_bench(total_bytes: u64, chunk_size: u32, threads: usize, json: bool) -> Result<()> {
    let threads = threads.clamp(1, 16);
    let chunk = (chunk_size as usize).clamp(64 * 1024, 16 * 1024 * 1024);
    let mut results = Vec::new();

    if !json {
        eprintln!(
            "Local SSD benchmark: {} | chunk {} | {} thread(s)\n",
            format_bytes(total_bytes),
            format_bytes(chunk as u64),
            threads
        );
    }

    for (label, mode) in [("direct (F_NOCACHE)", IoMode::Direct), ("buffered", IoMode::Buffered)] {
        let tmp = std::env::temp_dir().join(format!("tbcp-local-bench-{}.bin", std::process::id()));
        let (file, part) = create_part_file(&tmp, total_bytes, mode)?;
        let f_arc = Arc::new(file);

        let tw0 = Instant::now();
        std::thread::scope(|s| -> Result<()> {
            for tid in 0..threads {
                let f = Arc::clone(&f_arc);
                s.spawn(move || -> Result<()> {
                    let buf = vec![0xA5u8; chunk];
                    let mut off = (tid as u64) * (chunk as u64);
                    let stride = (threads as u64) * (chunk as u64);
                    while off < total_bytes {
                        let n = (total_bytes - off).min(chunk as u64) as usize;
                        pwrite_exact(&f, &buf[..n], off)?;
                        off += stride;
                    }
                    Ok(())
                });
            }
            Ok(())
        })?;
        f_arc.sync_all()?;
        let write_s = tw0.elapsed().as_secs_f64();
        drop(f_arc);

        let rf = Arc::new(open_for_read(&part, mode)?);
        let tr0 = Instant::now();
        std::thread::scope(|s| -> Result<()> {
            for tid in 0..threads {
                let f = Arc::clone(&rf);
                s.spawn(move || -> Result<()> {
                    let mut buf = vec![0u8; chunk];
                    let mut off = (tid as u64) * (chunk as u64);
                    let stride = (threads as u64) * (chunk as u64);
                    while off < total_bytes {
                        let n = (total_bytes - off).min(chunk as u64) as usize;
                        pread_exact(&f, &mut buf[..n], off)?;
                        off += stride;
                    }
                    Ok(())
                });
            }
            Ok(())
        })?;
        let read_s = tr0.elapsed().as_secs_f64();
        drop(rf);
        let _ = fs::remove_file(&part);

        let w_gbps = (total_bytes as f64 / 1e9) / write_s;
        let r_gbps = (total_bytes as f64 / 1e9) / read_s;
        if !json {
            eprintln!(
                "  {:<20} write: {:>6.2} GB/s  |  read: {:>6.2} GB/s",
                label, w_gbps, r_gbps
            );
        }
        results.push(LocalIoBenchResult {
            mode: label.to_string(),
            bytes: total_bytes,
            chunk_bytes: chunk as u32,
            threads,
            write_gb_per_sec: w_gbps,
            read_gb_per_sec: r_gbps,
        });
    }

    if json {
        println!("{}", serde_json::to_string_pretty(&results)?);
    }
    Ok(())
}

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyhow::{Context, Result, bail};

use crate::cli::{ConnOpts, CopyArgs, PathSpec, parse_path_spec};
use crate::control::ControlChannel;
use crate::discover::{
    DiscoveredRail, build_local_hello, discover_rdma_rails, handle_probe_open,
};
use crate::io_engine::{create_part_file, open_for_read, pwrite_exact};
use crate::planner::{
    build_chunk_plan, compute_skip_set, expand_tilde, resolve_dest_paths, scan_sources,
};
use crate::protocol::{
    BenchKind, CtrlMsg, IoMode, PROTOCOL_VERSION, SyncMode, TransportKind,
};
use crate::rdma::{RdmaDeviceInfo, RdmaRail};
use crate::tcp_fallback::{
    tcp_run_receiver, tcp_run_sender, tcp_run_stream_receiver, tcp_run_stream_sender,
};
use crate::transfer::{
    NoopProgress, ReceiverSink, SenderSource, compute_rail_sizing,
    finalize_receiver_dirs, handle_open_rails_server, open_rails_initiator,
    prepare_receiver_tree, rdma_run_receiver, rdma_run_sender, rdma_run_stream_receiver,
    rdma_run_stream_sender,
};
use crate::ui::{BarProgress, format_bytes, parse_size, print_transfer_summary};

#[derive(Clone, Debug)]
pub struct PeerHello {
    pub hostname: String,
    pub os_version: String,
    pub rdma_available: bool,
    pub rdma_error: Option<String>,
    pub tb_bridge_active: Option<bool>,
    pub devices: Vec<RdmaDeviceInfo>,
}

pub fn exchange_hello_initiator(ch: &mut ControlChannel) -> Result<(PeerHello, PeerHello)> {
    let local_msg = build_local_hello();
    ch.send_ctrl(&local_msg)?;
    let remote_msg = ch.recv_ctrl()?;
    let local = extract_hello(local_msg)?;
    let remote = extract_hello(remote_msg)?;
    Ok((local, remote))
}

pub fn exchange_hello_server(ch: &mut ControlChannel) -> Result<(PeerHello, PeerHello)> {
    let peer_msg = ch.recv_ctrl()?;
    let local_msg = build_local_hello();
    ch.send_ctrl(&local_msg)?;
    let peer = extract_hello(peer_msg)?;
    let local = extract_hello(local_msg)?;
    Ok((local, peer))
}

fn extract_hello(msg: CtrlMsg) -> Result<PeerHello> {
    match msg {
        CtrlMsg::Hello {
            version,
            hostname,
            os_version,
            rdma_available,
            rdma_error,
            tb_bridge_active,
            devices,
        } => {
            if version != PROTOCOL_VERSION {
                bail!(
                    "protocol version mismatch: local={PROTOCOL_VERSION}, remote={version} (upgrade tbcp on both Macs)"
                );
            }
            Ok(PeerHello {
                hostname,
                os_version,
                rdma_available,
                rdma_error,
                tb_bridge_active,
                devices,
            })
        }
        other => bail!("expected Hello handshake, got {other:?}"),
    }
}

pub fn connect_initiator(
    host: Option<&str>,
    conn: &ConnOpts,
    verbose: bool,
) -> Result<ControlChannel> {
    if let Some(ref addr) = conn.connect {
        ControlChannel::connect_tcp(addr)
    } else if let Some(h) = host {
        ControlChannel::connect_ssh(h, &conn.remote_bin, &conn.ssh_opts, verbose)
    } else {
        bail!("specify a remote host (host:path) or --connect <ip:port>");
    }
}

/// Discovers RDMA rails or explains concisely why RDMA couldn't be established.
#[allow(clippy::too_many_arguments)]
pub fn negotiate_transport(
    ch: &mut ControlChannel,
    local: &PeerHello,
    remote: &PeerHello,
    conn: &ConnOpts,
    force_tcp: bool,
    allow_fallback: bool,
    host_hint: &str,
    verbose: bool,
) -> Result<(TransportKind, Vec<DiscoveredRail>)> {
    if force_tcp {
        return Ok((TransportKind::Tcp, Vec::new()));
    }

    let mut reasons = Vec::new();
    if !local.rdma_available {
        reasons.push(format!(
            "local RDMA unavailable ({})",
            local.rdma_error.as_deref().unwrap_or("enable via `rdma_ctl enable` in Recovery")
        ));
    }
    if !remote.rdma_available {
        reasons.push(format!(
            "remote ({}) RDMA unavailable ({})",
            remote.hostname,
            remote.rdma_error.as_deref().unwrap_or("enable via `rdma_ctl enable` in Recovery")
        ));
    }
    if local.tb_bridge_active == Some(true) {
        reasons.push("local `Thunderbolt Bridge` is active (disable it in System Settings > Network)".to_string());
    }
    if remote.tb_bridge_active == Some(true) {
        reasons.push(format!(
            "remote ({}) `Thunderbolt Bridge` is active (disable it in System Settings > Network)",
            remote.hostname
        ));
    }

    let discovered = if local.rdma_available && remote.rdma_available {
        discover_rdma_rails(
            ch,
            &local.devices,
            &remote.devices,
            conn.dev.as_deref(),
            conn.gid_index,
            conn.max_rails,
            conn.probe_timeout_ms,
            verbose,
        )?
    } else {
        Vec::new()
    };

    if !discovered.is_empty() {
        return Ok((TransportKind::Rdma, discovered));
    }

    if reasons.is_empty() {
        let l_act = local.devices.iter().filter(|d| d.is_active).count();
        let r_act = remote.devices.iter().filter(|d| d.is_active).count();
        reasons.push(format!(
            "no verified direct Thunderbolt RDMA link found (local active ports: {l_act}, remote active ports: {r_act})"
        ));
    }
    let detail = reasons.join("; ");
    if allow_fallback {
        eprintln!("Warning: {detail}. Falling back to TCP.");
        return Ok((TransportKind::Tcp, Vec::new()));
    }
    bail!(
        "RDMA connection failed: {detail}.\n\
         Run `tbcp doctor {host_hint}` to diagnose cabling/ports, or pass `--fallback` to copy over TCP."
    );
}

/// Top-level `tbcp cp` / bare `tbcp SRC... DST` dispatcher.
pub fn run_copy(args: &CopyArgs, cancel: &AtomicBool) -> Result<()> {
    let chunk_u64 = parse_size(&args.chunk_size)?;
    if !(64 * 1024..=64 * 1024 * 1024).contains(&chunk_u64) {
        bail!("--chunk-size must be between 64K and 64M");
    }
    let requested_chunk = chunk_u64 as u32;
    let io_mode: IoMode = args.io.into();
    let sync_mode = args.sync_mode();
    let verify = !args.no_verify;

    let (src_raws, dst_raw) = args.paths.split_at(args.paths.len() - 1);
    let dst_spec = parse_path_spec(&dst_raw[0])?;
    let src_specs: Vec<PathSpec> = src_raws
        .iter()
        .map(|s| parse_path_spec(s))
        .collect::<Result<_>>()?;

    // Direct `--connect` mode: all local paths -> push to connected server.
    if args.conn.connect.is_some() {
        if src_specs.len() == 1 && src_specs[0] == PathSpec::Stdin {
            let dest_path = match dst_spec {
                PathSpec::Local(p) | PathSpec::Remote { path: p, .. } => p,
                PathSpec::Stdin => bail!("destination cannot be '-'"),
            };
            return run_push_stream(None, &dest_path, args, requested_chunk, io_mode, verify, cancel);
        }
        let local_srcs: Vec<PathBuf> = src_specs
            .into_iter()
            .map(|s| match s {
                PathSpec::Local(p) => Ok(expand_tilde(&p)),
                _ => bail!("with --connect, source paths must be local (or '-' for stdin)"),
            })
            .collect::<Result<_>>()?;
        let dest_path = match dst_spec {
            PathSpec::Local(p) | PathSpec::Remote { path: p, .. } => p,
            PathSpec::Stdin => bail!("destination cannot be '-'"),
        };
        return run_push(
            None,
            &local_srcs,
            &dest_path,
            args,
            requested_chunk,
            io_mode,
            sync_mode,
            verify,
            cancel,
        );
    }

    match dst_spec {
        PathSpec::Remote { host, path } => {
            if src_specs.len() == 1 && src_specs[0] == PathSpec::Stdin {
                return run_push_stream(
                    Some(&host),
                    &path,
                    args,
                    requested_chunk,
                    io_mode,
                    verify,
                    cancel,
                );
            }
            let local_srcs: Vec<PathBuf> = src_specs
                .into_iter()
                .map(|s| match s {
                    PathSpec::Local(p) => Ok(expand_tilde(&p)),
                    PathSpec::Remote { .. } => {
                        bail!("remote-to-remote copy is not supported; run tbcp from one of the two Macs")
                    }
                    PathSpec::Stdin => bail!("stdin '-' cannot be combined with multiple sources"),
                })
                .collect::<Result<_>>()?;
            run_push(
                Some(&host),
                &local_srcs,
                &path,
                args,
                requested_chunk,
                io_mode,
                sync_mode,
                verify,
                cancel,
            )
        }
        PathSpec::Local(local_dst) => {
            // Pull: all sources must share the same remote host.
            let mut remote_host: Option<String> = None;
            let mut remote_srcs = Vec::with_capacity(src_specs.len());
            for s in src_specs {
                match s {
                    PathSpec::Remote { host, path } => {
                        if let Some(ref h) = remote_host {
                            if h != &host {
                                bail!("all remote pull sources must be on the same host");
                            }
                        } else {
                            remote_host = Some(host);
                        }
                        remote_srcs.push(path);
                    }
                    PathSpec::Local(_) => {
                        bail!("local-to-local copy? Use `host:path` for one side (or `--connect <addr>`)")
                    }
                    PathSpec::Stdin => bail!("stdin source requires a remote destination `host:path`"),
                }
            }
            let host = remote_host.context("missing remote source host")?;
            run_pull(
                &host,
                &remote_srcs,
                &local_dst,
                args,
                requested_chunk,
                io_mode,
                sync_mode,
                verify,
                cancel,
            )
        }
        PathSpec::Stdin => bail!("destination cannot be '-'"),
    }
}

#[allow(clippy::too_many_arguments)]
fn run_push(
    host: Option<&str>,
    sources: &[PathBuf],
    dest: &str,
    args: &CopyArgs,
    requested_chunk: u32,
    io_mode: IoMode,
    sync_mode: SyncMode,
    verify: bool,
    cancel: &AtomicBool,
) -> Result<()> {
    let scan = scan_sources(sources, sync_mode == SyncMode::Checksum)?;
    let mut ch = connect_initiator(host, &args.conn, args.verbose)?;
    let (local_hello, remote_hello) = exchange_hello_initiator(&mut ch)?;

    let host_hint = host
        .or(args.conn.connect.as_deref())
        .unwrap_or("<host>");
    let (transport, discovered) = negotiate_transport(
        &mut ch,
        &local_hello,
        &remote_hello,
        &args.conn,
        args.tcp,
        args.fallback,
        host_hint,
        args.verbose,
    )?;

    let sizing = compute_rail_sizing(requested_chunk, args.window, &discovered);
    let effective_chunk = if transport == TransportKind::Rdma {
        sizing.chunk_size
    } else {
        requested_chunk
    };

    let (rails, credits) = if transport == TransportKind::Rdma {
        open_rails_initiator(&mut ch, &discovered, sizing, false)?
    } else {
        (Vec::new(), Vec::new())
    };

    ch.send_ctrl(&CtrlMsg::PushInit {
        dest: dest.to_string(),
        dest_is_dir: scan.dest_is_dir,
        transport,
        chunk_size: effective_chunk,
        io_mode,
        io_threads: args.io_threads as u32,
        verify,
        sync_mode,
        dry_run: args.dry_run,
        entries: scan.entries.clone(),
    })?;

    let skip_ids: HashSet<u32> = match ch.recv_ctrl()? {
        CtrlMsg::PushPlan { skip_file_ids } => skip_file_ids.into_iter().collect(),
        other => bail!("expected PushPlan from receiver, got {other:?}"),
    };

    let plan = build_chunk_plan(&scan.entries, &skip_ids, effective_chunk);
    if args.dry_run {
        if !args.quiet {
            eprintln!(
                "[dry-run] Would transfer {} ({} chunks), skipping {} files ({})",
                format_bytes(plan.total_data_bytes),
                plan.tasks.len(),
                plan.skipped_files,
                format_bytes(plan.skipped_bytes),
            );
        }
        return Ok(());
    }

    let rail_labels: Vec<String> = discovered
        .iter()
        .map(|d| format!("{}->{}", d.local_dev, d.remote_dev))
        .collect();
    let bar_label = if transport == TransportKind::Rdma {
        format!("RDMA x{}", rails.len())
    } else {
        "TCP".to_string()
    };
    let bar = BarProgress::new(plan.total_data_bytes, bar_label, args.quiet || args.json);

    let (mut reader, mut writer, child_guard) = ch.split();
    let stats = match transport {
        TransportKind::Rdma => rdma_run_sender(
            &rails,
            &credits,
            sizing.slot_bytes,
            &mut reader,
            Some(&mut writer),
            SenderSource::Files {
                plan: &plan,
                local_paths: &scan.local_paths,
                io_mode,
            },
            args.io_threads,
            verify,
            &bar,
            cancel,
        )?,
        TransportKind::Tcp => tcp_run_sender(
            &mut reader,
            &mut writer,
            SenderSource::Files {
                plan: &plan,
                local_paths: &scan.local_paths,
                io_mode,
            },
            verify,
            &bar,
            cancel,
        )?,
    };

    bar.finish();
    drop(rails);
    drop(writer);
    drop(reader);
    let _ = child_guard.finish();

    let tname = if transport == TransportKind::Rdma { "RDMA" } else { "TCP" };
    print_transfer_summary(
        &stats,
        tname,
        &rail_labels,
        plan.skipped_files,
        plan.skipped_bytes,
        args.json,
        args.quiet,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_push_stream(
    host: Option<&str>,
    dest: &str,
    args: &CopyArgs,
    requested_chunk: u32,
    io_mode: IoMode,
    verify: bool,
    cancel: &AtomicBool,
) -> Result<()> {
    let mut ch = connect_initiator(host, &args.conn, args.verbose)?;
    let (local_hello, remote_hello) = exchange_hello_initiator(&mut ch)?;
    let host_hint = host
        .or(args.conn.connect.as_deref())
        .unwrap_or("<host>");

    let (transport, discovered) = negotiate_transport(
        &mut ch,
        &local_hello,
        &remote_hello,
        &args.conn,
        args.tcp,
        args.fallback,
        host_hint,
        args.verbose,
    )?;

    let sizing = compute_rail_sizing(requested_chunk, args.window, &discovered);
    let effective_chunk = if transport == TransportKind::Rdma {
        sizing.chunk_size
    } else {
        requested_chunk
    };

    let (rails, credits) = if transport == TransportKind::Rdma {
        open_rails_initiator(&mut ch, &discovered, sizing, false)?
    } else {
        (Vec::new(), Vec::new())
    };

    ch.send_ctrl(&CtrlMsg::PushStreamInit {
        dest: dest.to_string(),
        transport,
        chunk_size: effective_chunk,
        io_mode,
        verify,
    })?;
    match ch.recv_ctrl()? {
        CtrlMsg::StreamReady => {}
        other => bail!("expected StreamReady, got {other:?}"),
    }

    let rail_labels: Vec<String> = discovered
        .iter()
        .map(|d| format!("{}->{}", d.local_dev, d.remote_dev))
        .collect();
    let bar_label = if transport == TransportKind::Rdma {
        format!("RDMA x{} (stdin)", rails.len())
    } else {
        "TCP (stdin)".to_string()
    };
    let bar = BarProgress::new(0, bar_label, args.quiet || args.json);

    let (mut reader, mut writer, child_guard) = ch.split();
    let stdin = std::io::stdin();
    let stats = match transport {
        TransportKind::Rdma => rdma_run_stream_sender(
            &rails,
            &credits,
            &mut reader,
            &mut writer,
            stdin.lock(),
            effective_chunk,
            verify,
            &bar,
            cancel,
        )?,
        TransportKind::Tcp => tcp_run_stream_sender(
            &mut reader,
            &mut writer,
            stdin.lock(),
            effective_chunk,
            verify,
            &bar,
            cancel,
        )?,
    };

    bar.finish();
    drop(rails);
    drop(writer);
    drop(reader);
    let _ = child_guard.finish();

    let tname = if transport == TransportKind::Rdma { "RDMA" } else { "TCP" };
    print_transfer_summary(&stats, tname, &rail_labels, 0, 0, args.json, args.quiet);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_pull(
    host: &str,
    remote_sources: &[String],
    local_dest: &str,
    args: &CopyArgs,
    requested_chunk: u32,
    io_mode: IoMode,
    sync_mode: SyncMode,
    verify: bool,
    cancel: &AtomicBool,
) -> Result<()> {
    let mut ch = connect_initiator(Some(host), &args.conn, args.verbose)?;
    let (local_hello, remote_hello) = exchange_hello_initiator(&mut ch)?;

    let (transport, discovered) = negotiate_transport(
        &mut ch,
        &local_hello,
        &remote_hello,
        &args.conn,
        args.tcp,
        args.fallback,
        host,
        args.verbose,
    )?;

    let sizing = compute_rail_sizing(requested_chunk, args.window, &discovered);
    let effective_chunk = if transport == TransportKind::Rdma {
        sizing.chunk_size
    } else {
        requested_chunk
    };

    let (rails, _credits) = if transport == TransportKind::Rdma {
        open_rails_initiator(&mut ch, &discovered, sizing, true)?
    } else {
        (Vec::new(), Vec::new())
    };

    ch.send_ctrl(&CtrlMsg::PullInit {
        sources: remote_sources.to_vec(),
        transport,
        chunk_size: effective_chunk,
        io_mode,
        io_threads: args.io_threads as u32,
        verify,
        sync_mode,
        dry_run: args.dry_run,
    })?;

    let (dest_is_dir, entries) = match ch.recv_ctrl()? {
        CtrlMsg::PullManifest {
            dest_is_dir,
            entries,
        } => (dest_is_dir, entries),
        other => bail!("expected PullManifest, got {other:?}"),
    };

    let dest_paths = resolve_dest_paths(local_dest, dest_is_dir, &entries)?;
    let skip_vec = compute_skip_set(&entries, &dest_paths, sync_mode);
    let skip_set: HashSet<u32> = skip_vec.iter().copied().collect();
    let plan = build_chunk_plan(&entries, &skip_set, effective_chunk);

    ch.send_ctrl(&CtrlMsg::PushPlan {
        skip_file_ids: skip_vec,
    })?;

    if args.dry_run {
        if !args.quiet {
            eprintln!(
                "[dry-run] Would pull {} ({} chunks), skipping {} files ({})",
                format_bytes(plan.total_data_bytes),
                plan.tasks.len(),
                plan.skipped_files,
                format_bytes(plan.skipped_bytes),
            );
        }
        return Ok(());
    }

    prepare_receiver_tree(&entries, &dest_paths, &plan.empty_file_ids, args.fsync)?;
    let entry_map: HashMap<u32, _> = entries.iter().cloned().map(|e| (e.id, e)).collect();

    let rail_labels: Vec<String> = discovered
        .iter()
        .map(|d| format!("{}<-{}", d.local_dev, d.remote_dev))
        .collect();
    let bar_label = if transport == TransportKind::Rdma {
        format!("RDMA x{}", rails.len())
    } else {
        "TCP".to_string()
    };
    let bar = BarProgress::new(plan.total_data_bytes, bar_label, args.quiet || args.json);

    let (mut reader, mut writer, child_guard) = ch.split();
    let stats = match transport {
        TransportKind::Rdma => rdma_run_receiver(
            &rails,
            sizing.slot_bytes,
            &mut writer,
            ReceiverSink::Files {
                entries: &entry_map,
                dest_paths: &dest_paths,
                plan: &plan,
                io_mode,
                do_fsync: args.fsync,
            },
            args.io_threads,
            &bar,
            cancel,
        )?,
        TransportKind::Tcp => tcp_run_receiver(
            &mut reader,
            &mut writer,
            ReceiverSink::Files {
                entries: &entry_map,
                dest_paths: &dest_paths,
                plan: &plan,
                io_mode,
                do_fsync: args.fsync,
            },
            &bar,
            cancel,
        )?,
    };

    finalize_receiver_dirs(&entries, &dest_paths);
    bar.finish();
    drop(rails);
    drop(writer);
    drop(reader);
    let _ = child_guard.finish();

    let tname = if transport == TransportKind::Rdma { "RDMA" } else { "TCP" };
    print_transfer_summary(
        &stats,
        tname,
        &rail_labels,
        plan.skipped_files,
        plan.skipped_bytes,
        args.json,
        args.quiet,
    );
    Ok(())
}

/// Runs a single server-side session (SSH `--stdio` or TCP `tbcp serve`).
pub fn run_server_session(
    mut ch: ControlChannel,
    base_dir: Option<&Path>,
    do_fsync: bool,
    verbose: bool,
    cancel: &AtomicBool,
) -> Result<()> {
    let (_local_hello, _peer_hello) = exchange_hello_server(&mut ch)?;

    let mut open_rails: Vec<Arc<RdmaRail>> = Vec::new();
    let mut rail_credits: Vec<u32> = Vec::new();
    let mut rail_slot_bytes: u32 = 0;

    loop {
        let msg = match ch.recv_ctrl() {
            Ok(m) => m,
            Err(_) => return Ok(()), // Clean EOF from client.
        };

        match msg {
            CtrlMsg::ProbeOpen {
                dev_name,
                sgid_index,
                peer_endpoint,
                token,
            } => {
                if verbose {
                    eprintln!("[serve] ProbeOpen dev={dev_name} sgid={sgid_index}");
                }
                handle_probe_open(&mut ch, &dev_name, sgid_index, peer_endpoint, token, 45)?;
            }
            CtrlMsg::OpenRails {
                devices,
                num_slots,
                slot_bytes,
                max_wr,
                remote_is_receiver,
            } => {
                if verbose {
                    eprintln!(
                        "[serve] OpenRails count={} slots={} slot_bytes={}",
                        devices.len(),
                        num_slots,
                        slot_bytes
                    );
                }
                // Close any prior rails strictly LIFO before opening new ones.
                open_rails.clear();
                let (rails, credits) = handle_open_rails_server(
                    &mut ch,
                    &devices,
                    num_slots,
                    slot_bytes,
                    max_wr,
                    remote_is_receiver,
                )?;
                open_rails = rails;
                rail_credits = credits;
                rail_slot_bytes = slot_bytes;
            }
            CtrlMsg::PushInit {
                dest,
                dest_is_dir,
                transport,
                chunk_size,
                io_mode,
                io_threads,
                sync_mode,
                dry_run,
                entries,
                ..
            } => {
                let effective_dest = anchor_dest(&dest, base_dir);
                let dest_paths = resolve_dest_paths(&effective_dest, dest_is_dir, &entries)?;
                let skip_vec = compute_skip_set(&entries, &dest_paths, sync_mode);
                let skip_set: HashSet<u32> = skip_vec.iter().copied().collect();
                let plan = build_chunk_plan(&entries, &skip_set, chunk_size);

                ch.send_ctrl(&CtrlMsg::PushPlan {
                    skip_file_ids: skip_vec,
                })?;
                if dry_run {
                    return Ok(());
                }

                prepare_receiver_tree(&entries, &dest_paths, &plan.empty_file_ids, do_fsync)?;
                let entry_map: HashMap<u32, _> = entries.iter().cloned().map(|e| (e.id, e)).collect();
                let (mut reader, mut writer, _g) = ch.split();
                let noop = NoopProgress;
                let res = match transport {
                    TransportKind::Rdma => rdma_run_receiver(
                        &open_rails,
                        rail_slot_bytes,
                        &mut writer,
                        ReceiverSink::Files {
                            entries: &entry_map,
                            dest_paths: &dest_paths,
                            plan: &plan,
                            io_mode,
                            do_fsync,
                        },
                        io_threads as usize,
                        &noop,
                        cancel,
                    ),
                    TransportKind::Tcp => tcp_run_receiver(
                        &mut reader,
                        &mut writer,
                        ReceiverSink::Files {
                            entries: &entry_map,
                            dest_paths: &dest_paths,
                            plan: &plan,
                            io_mode,
                            do_fsync,
                        },
                        &noop,
                        cancel,
                    ),
                };
                if let Err(ref e) = res {
                    let _ = writer.write_ctrl(&CtrlMsg::Error {
                        message: e.to_string(),
                    });
                } else {
                    finalize_receiver_dirs(&entries, &dest_paths);
                }
                open_rails.clear();
                return res.map(|_| ());
            }
            CtrlMsg::PushStreamInit {
                dest,
                transport,
                chunk_size,
                io_mode,
                ..
            } => {
                let effective_dest = expand_tilde(&anchor_dest(&dest, base_dir));
                ch.send_ctrl(&CtrlMsg::StreamReady)?;
                let (mut reader, mut writer, _g) = ch.split();
                let noop = NoopProgress;
                let res = match transport {
                    TransportKind::Rdma => rdma_run_stream_receiver(
                        &open_rails,
                        rail_slot_bytes,
                        chunk_size,
                        &mut reader,
                        &mut writer,
                        &effective_dest,
                        io_mode,
                        do_fsync,
                        &noop,
                        cancel,
                    ),
                    TransportKind::Tcp => tcp_run_stream_receiver(
                        &mut reader,
                        &mut writer,
                        &effective_dest,
                        chunk_size,
                        io_mode,
                        do_fsync,
                        &noop,
                        cancel,
                    ),
                };
                if let Err(ref e) = res {
                    let _ = writer.write_ctrl(&CtrlMsg::Error {
                        message: e.to_string(),
                    });
                }
                open_rails.clear();
                return res.map(|_| ());
            }
            CtrlMsg::PullInit {
                sources,
                transport,
                chunk_size,
                io_mode,
                io_threads,
                verify,
                sync_mode,
                dry_run,
            } => {
                let src_paths: Vec<PathBuf> = sources
                    .iter()
                    .map(|s| expand_tilde(&anchor_dest(s, base_dir)))
                    .collect();
                let scan = scan_sources(&src_paths, sync_mode == SyncMode::Checksum)?;
                ch.send_ctrl(&CtrlMsg::PullManifest {
                    dest_is_dir: scan.dest_is_dir,
                    entries: scan.entries.clone(),
                })?;

                let skip_ids: HashSet<u32> = match ch.recv_ctrl()? {
                    CtrlMsg::PushPlan { skip_file_ids } => skip_file_ids.into_iter().collect(),
                    other => bail!("expected PushPlan in pull, got {other:?}"),
                };
                if dry_run {
                    return Ok(());
                }

                let plan = build_chunk_plan(&scan.entries, &skip_ids, chunk_size);
                let (mut reader, mut writer, _g) = ch.split();
                let noop = NoopProgress;
                let res = match transport {
                    TransportKind::Rdma => rdma_run_sender(
                        &open_rails,
                        &rail_credits,
                        rail_slot_bytes,
                        &mut reader,
                        Some(&mut writer),
                        SenderSource::Files {
                            plan: &plan,
                            local_paths: &scan.local_paths,
                            io_mode,
                        },
                        io_threads as usize,
                        verify,
                        &noop,
                        cancel,
                    ),
                    TransportKind::Tcp => tcp_run_sender(
                        &mut reader,
                        &mut writer,
                        SenderSource::Files {
                            plan: &plan,
                            local_paths: &scan.local_paths,
                            io_mode,
                        },
                        verify,
                        &noop,
                        cancel,
                    ),
                };
                if let Err(ref e) = res {
                    let _ = writer.write_ctrl(&CtrlMsg::Error {
                        message: e.to_string(),
                    });
                }
                open_rails.clear();
                return res.map(|_| ());
            }
            CtrlMsg::BenchInit {
                kind,
                transport,
                total_bytes,
                chunk_size,
                io_mode,
                io_threads,
                ..
            } => {
                let total_chunks = total_bytes.div_ceil(chunk_size as u64);
                let temp_guard = if kind == BenchKind::Disk {
                    let base = base_dir
                        .map(PathBuf::from)
                        .unwrap_or_else(std::env::temp_dir);
                    let target = base.join(format!("tbcp-bench-recv-{}.bin", std::process::id()));
                    let (f, part) = create_part_file(&target, total_bytes, io_mode)?;
                    Some((Arc::new(f), part))
                } else {
                    None
                };

                ch.send_ctrl(&CtrlMsg::BenchReady)?;

                let disk_file = temp_guard.as_ref().map(|(f, _)| Arc::clone(f));
                let noop = NoopProgress;
                let res = match transport {
                    TransportKind::Rdma => rdma_run_receiver(
                        &open_rails,
                        rail_slot_bytes,
                        &mut ch.writer,
                        ReceiverSink::Bench {
                            total_chunks,
                            chunk_size,
                            total_bytes,
                            disk_file,
                        },
                        io_threads as usize,
                        &noop,
                        cancel,
                    ),
                    TransportKind::Tcp => tcp_run_receiver(
                        &mut ch.reader,
                        &mut ch.writer,
                        ReceiverSink::Bench {
                            total_chunks,
                            chunk_size,
                            total_bytes,
                            disk_file,
                        },
                        &noop,
                        cancel,
                    ),
                };

                if let Some((f, part)) = temp_guard {
                    drop(f);
                    let _ = fs::remove_file(part);
                }
                if let Err(e) = res {
                    let _ = ch.send_ctrl(&CtrlMsg::Error {
                        message: e.to_string(),
                    });
                    open_rails.clear();
                    return Err(e);
                }
                // Keep looping so initiator can run multiple bench phases (RAM -> Disk -> TCP) on one session!
            }
            CtrlMsg::DoctorDone => {
                open_rails.clear();
                return Ok(());
            }
            other => {
                let msg = format!("unexpected control message in server loop: {other:?}");
                let _ = ch.send_ctrl(&CtrlMsg::Error {
                    message: msg.clone(),
                });
                open_rails.clear();
                bail!(msg);
            }
        }
    }
}

fn anchor_dest(dest: &str, base_dir: Option<&Path>) -> String {
    if let Some(base) = base_dir {
        let p = Path::new(dest);
        if !p.is_absolute() && !dest.starts_with('~') {
            return base.join(p).to_string_lossy().into_owned();
        }
    }
    dest.to_string()
}

/// Helper used by `bench.rs` to create a temporary benchmark source file on sender.
pub fn create_bench_source_file(total_bytes: u64, io_mode: IoMode) -> Result<(Arc<fs::File>, PathBuf)> {
    let tmp = std::env::temp_dir().join(format!("tbcp-bench-src-{}.bin", std::process::id()));
    let (file, part) = create_part_file(&tmp, total_bytes, io_mode)?;
    let block = vec![0x5Au8; 4 * 1024 * 1024];
    let mut off = 0u64;
    while off < total_bytes {
        let n = (total_bytes - off).min(block.len() as u64) as usize;
        pwrite_exact(&file, &block[..n], off)?;
        off += n as u64;
    }
    drop(file);
    let rf = open_for_read(&part, io_mode)?;
    Ok((Arc::new(rf), part))
}

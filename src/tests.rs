use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Cursor;
use std::net::TcpListener;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use tempfile::TempDir;

use crate::cli::{CliIoMode, ConnOpts, CopyArgs, PathSpec, parse_path_spec};
use crate::control::ControlChannel;
use crate::discover::DiscoveredRail;
use crate::io_engine::{hash_file_xxh3, sanitize_rel_path, set_mtime_path};
use crate::planner::{build_chunk_plan, resolve_dest_paths, scan_sources};
use crate::protocol::{
    CHUNK_FLAG_FILE, CHUNK_FLAG_UNVERIFIED, CHUNK_FOOTER_LEN, ChunkFooter, CtrlMsg, EntryKind,
    Frame, IoMode, ManifestEntry, SyncMode, TransportKind, read_frame, read_magic, write_frame,
    write_magic,
};
use crate::rdma::{RdmaRail, RdmaWorkReq, list_devices, rdma_available};
use crate::session::{
    exchange_hello_initiator, run_copy, run_server_session,
};
use crate::tcp_fallback::{tcp_run_receiver, tcp_run_stream_sender};
use crate::transfer::{NoopProgress, ReceiverSink, compute_rail_sizing, finalize_receiver_dirs, prepare_receiver_tree};
use crate::ui::parse_size;

#[test]
fn test_chunk_footer_roundtrip_and_magic() {
    let f = ChunkFooter::new(42, CHUNK_FLAG_FILE, 2, 4_194_304, 0xdead_beef_cafe_babe);
    let mut buf = [0u8; CHUNK_FOOTER_LEN];
    f.write_to(&mut buf);
    let decoded = ChunkFooter::read_from(&buf).expect("valid footer");
    assert_eq!(decoded, f);
    assert!(decoded.is_verified());

    let unv = ChunkFooter::new(7, CHUNK_FLAG_FILE | CHUNK_FLAG_UNVERIFIED, 0, 128, 0);
    unv.write_to(&mut buf);
    let d2 = ChunkFooter::read_from(&buf).unwrap();
    assert!(!d2.is_verified());

    buf[0] ^= 0xff;
    assert!(ChunkFooter::read_from(&buf).is_none());
}

#[test]
fn test_protocol_frames_roundtrip() {
    let mut wire = Vec::new();
    write_magic(&mut wire).unwrap();
    write_frame(
        &mut wire,
        &Frame::AckCredit {
            rail_id: 1,
            credit_delta: 4,
            chunk_ids: vec![10, 11, 12, 13],
        },
    )
    .unwrap();
    write_frame(
        &mut wire,
        &Frame::Nack {
            rail_id: u16::MAX,
            credit_delta: 0,
            chunk_ids: vec![99],
        },
    )
    .unwrap();
    write_frame(
        &mut wire,
        &Frame::TcpChunk {
            chunk_id: 3,
            flags: CHUNK_FLAG_FILE,
            xxh3: 0x1234,
            payload: vec![1, 2, 3, 4, 5],
        },
    )
    .unwrap();
    write_frame(
        &mut wire,
        &Frame::StreamEof {
            total_chunks: 5,
            total_bytes: 12345,
        },
    )
    .unwrap();
    write_frame(
        &mut wire,
        &Frame::Done {
            total_bytes: 99999,
            retransmits: 2,
            elapsed_ns: 42_000_000,
        },
    )
    .unwrap();

    let mut cur = Cursor::new(wire);
    read_magic(&mut cur).unwrap();

    match read_frame(&mut cur).unwrap() {
        Frame::AckCredit {
            rail_id,
            credit_delta,
            chunk_ids,
        } => {
            assert_eq!(rail_id, 1);
            assert_eq!(credit_delta, 4);
            assert_eq!(chunk_ids, vec![10, 11, 12, 13]);
        }
        other => panic!("unexpected: {other:?}"),
    }
    match read_frame(&mut cur).unwrap() {
        Frame::Nack {
            rail_id,
            credit_delta,
            chunk_ids,
        } => {
            assert_eq!(rail_id, u16::MAX);
            assert_eq!(credit_delta, 0);
            assert_eq!(chunk_ids, vec![99]);
        }
        other => panic!("unexpected: {other:?}"),
    }
    match read_frame(&mut cur).unwrap() {
        Frame::TcpChunk {
            chunk_id,
            xxh3,
            payload,
            ..
        } => {
            assert_eq!(chunk_id, 3);
            assert_eq!(xxh3, 0x1234);
            assert_eq!(payload, vec![1, 2, 3, 4, 5]);
        }
        other => panic!("unexpected: {other:?}"),
    }
    match read_frame(&mut cur).unwrap() {
        Frame::StreamEof {
            total_chunks,
            total_bytes,
        } => {
            assert_eq!(total_chunks, 5);
            assert_eq!(total_bytes, 12345);
        }
        other => panic!("unexpected: {other:?}"),
    }
    match read_frame(&mut cur).unwrap() {
        Frame::Done {
            total_bytes,
            retransmits,
            elapsed_ns,
        } => {
            assert_eq!(total_bytes, 99999);
            assert_eq!(retransmits, 2);
            assert_eq!(elapsed_ns, 42_000_000);
        }
        other => panic!("unexpected: {other:?}"),
    }
}

#[test]
fn test_parse_path_spec_and_sizes() {
    assert_eq!(parse_path_spec("-").unwrap(), PathSpec::Stdin);
    assert_eq!(
        parse_path_spec("mac2:~/models/").unwrap(),
        PathSpec::Remote {
            host: "mac2".into(),
            path: "~/models/".into()
        }
    );
    assert_eq!(
        parse_path_spec("user@mac2.local:/tmp/a").unwrap(),
        PathSpec::Remote {
            host: "user@mac2.local".into(),
            path: "/tmp/a".into()
        }
    );
    assert_eq!(
        parse_path_spec("[fe80::1]:/data").unwrap(),
        PathSpec::Remote {
            host: "fe80::1".into(),
            path: "/data".into()
        }
    );
    assert_eq!(
        parse_path_spec("./dir:with:colon/file.bin").unwrap(),
        PathSpec::Local("./dir:with:colon/file.bin".into())
    );
    assert_eq!(
        parse_path_spec("/abs/path:1").unwrap(),
        PathSpec::Local("/abs/path:1".into())
    );

    assert_eq!(parse_size("4M").unwrap(), 4 * 1024 * 1024);
    assert_eq!(parse_size("2G").unwrap(), 2 * 1024 * 1024 * 1024);
    assert_eq!(parse_size("512K").unwrap(), 512 * 1024);
    assert_eq!(parse_size("1.5M").unwrap(), 1536 * 1024);
    assert!(parse_size("10X").is_err());
}

#[test]
fn test_sanitize_rel_path_blocks_traversal() {
    assert!(sanitize_rel_path("../etc/passwd").is_err());
    assert!(sanitize_rel_path("a/../../etc/passwd").is_err());
    assert!(sanitize_rel_path("/etc/passwd").is_err());
    assert!(sanitize_rel_path("bad\0name").is_err());
    assert!(sanitize_rel_path("").is_err());
    assert_eq!(
        sanitize_rel_path("models/qwen/config.json").unwrap(),
        PathBuf::from("models/qwen/config.json")
    );
}

#[test]
fn test_chunk_plan_packing_and_clamping() {
    let entries = vec![
        ManifestEntry {
            id: 0,
            rel_path: "big.bin".into(),
            kind: EntryKind::File,
            size: 10 * 1024 * 1024 + 123,
            mode: 0o644,
            mtime_sec: 1000,
            mtime_nsec: 0,
            symlink_target: None,
            file_hash: None,
        },
        ManifestEntry {
            id: 1,
            rel_path: "empty.txt".into(),
            kind: EntryKind::File,
            size: 0,
            mode: 0o644,
            mtime_sec: 1000,
            mtime_nsec: 0,
            symlink_target: None,
            file_hash: None,
        },
        ManifestEntry {
            id: 2,
            rel_path: "s1.json".into(),
            kind: EntryKind::File,
            size: 500,
            mode: 0o644,
            mtime_sec: 1000,
            mtime_nsec: 0,
            symlink_target: None,
            file_hash: None,
        },
        ManifestEntry {
            id: 3,
            rel_path: "s2.json".into(),
            kind: EntryKind::File,
            size: 700,
            mode: 0o644,
            mtime_sec: 1000,
            mtime_nsec: 0,
            symlink_target: None,
            file_hash: None,
        },
    ];

    let plan = build_chunk_plan(&entries, &HashSet::new(), 4 * 1024 * 1024);
    assert_eq!(plan.empty_file_ids, vec![1]);
    assert_eq!(plan.large_file_chunks.get(&0), Some(&3)); // 4M + 4M + (2M+123)
    assert_eq!(plan.tasks.len(), 4); // 3 large slices + 1 packed batch of 2 small files
    assert_eq!(plan.total_data_bytes, 10 * 1024 * 1024 + 123 + 500 + 700);

    // Hardware MR clamp check (Apple TB5 max_mr_size = 16,384,000).
    let rail = DiscoveredRail {
        local_dev: "rdma_en2".into(),
        local_sgid: 2,
        remote_dev: "rdma_en2".into(),
        remote_sgid: 2,
        rtt_us: 10,
        speed_gbps: 80.0,
        local_addr: "192.0.2.1".into(),
        remote_addr: "192.0.2.2".into(),
        max_mr_size: 16_384_000,
        max_msg_sz: 16_777_216,
    };
    let sizing = compute_rail_sizing(32 * 1024 * 1024, None, &[rail]);
    assert!((sizing.slot_bytes as u64) < 16_384_000);
    assert_eq!(sizing.chunk_size % 16384, 0);
}

#[test]
fn test_rdma_hardware_open_post_recv_and_lifo_close() {
    if rdma_available().is_err() {
        return;
    }
    let devs = list_devices().unwrap();
    let Some(active) = devs.iter().find(|d| d.is_active && !d.gids.is_empty()) else {
        return;
    };
    let sgid = active.gids[0].index;
    // Open 16 x 4 MiB slots (packed across MRs strictly <= max_mr_size), prepost recvs, and drop cleanly.
    let slot_bytes = 4 * 1024 * 1024 + CHUNK_FOOTER_LEN as u32;
    let rail = RdmaRail::open(&active.name, sgid, 16, slot_bytes, 32, 32, 12345)
        .expect("open RdmaRail on active port");
    assert_eq!(rail.num_slots, 16);
    assert!(rail.num_mrs <= 6, "expected sub-MR packing, got {} MRs", rail.num_mrs);

    let reqs: Vec<RdmaWorkReq> = (0..16)
        .map(|i| RdmaWorkReq {
            slot_idx: i,
            length: slot_bytes,
            wr_id: i as u64,
        })
        .collect();
    rail.post_recv_batch(&reqs).expect("post_recv_batch");
    // Drop runs strict LIFO teardown (RESET -> destroy_qp -> destroy_cq -> dereg_mr -> dealloc_pd -> close_device).
    drop(rail);
}

fn spawn_local_tcp_server(base_dir: PathBuf, count: usize) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let h = std::thread::spawn(move || {
        let cancel = AtomicBool::new(false);
        for _ in 0..count {
            let (ch, _) = ControlChannel::accept_tcp(&listener).unwrap();
            run_server_session(ch, Some(&base_dir), false, false, &cancel).unwrap();
        }
    });
    (addr, h)
}

fn make_copy_args(connect: String, paths: Vec<String>, sync: bool, checksum: bool) -> CopyArgs {
    CopyArgs {
        conn: ConnOpts {
            dev: None,
            max_rails: None,
            gid_index: None,
            connect: Some(connect),
            remote_bin: "tbcp".into(),
            ssh_opts: vec![],
            probe_timeout_ms: 120,
        },
        chunk_size: "1M".into(),
        window: None,
        io: CliIoMode::Auto,
        io_threads: 4,
        sync,
        checksum,
        no_verify: false,
        fsync: false,
        fallback: false,
        tcp: true,
        dry_run: false,
        json: false,
        quiet: true,
        verbose: false,
        _recursive: false,
        paths,
    }
}

#[test]
fn test_end_to_end_push_directory_tree_sync_and_checksum() {
    let tmp = TempDir::new().unwrap();
    let src_root = tmp.path().join("src_tree");
    let dst_base = tmp.path().join("dst_base");
    fs::create_dir_all(src_root.join("nested/empty_dir")).unwrap();
    fs::create_dir_all(&dst_base).unwrap();

    // 1. Large multi-chunk file (5.3 MiB across 6 chunks at 1 MiB chunk size)
    let big_path = src_root.join("weights.safetensors");
    let big_data: Vec<u8> = (0..(5 * 1024 * 1024 + 314_159))
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    fs::write(&big_path, &big_data).unwrap();
    fs::set_permissions(&big_path, fs::Permissions::from_mode(0o750)).unwrap();
    set_mtime_path(&big_path, 1_700_000_000, 0);

    // 2. Empty file
    fs::write(src_root.join("empty.txt"), []).unwrap();

    // 3. 35 small packed files
    for i in 0..35 {
        let p = src_root.join(format!("nested/small_{i:02}.json"));
        let body = format!("{{\"index\":{i},\"payload\":\"{}\"}}", "x".repeat(i * 137 + 11));
        fs::write(&p, body).unwrap();
    }

    // 4. Symlink
    symlink("weights.safetensors", src_root.join("latest.safetensors")).unwrap();

    let (addr, server_h) = spawn_local_tcp_server(dst_base.clone(), 3);
    let cancel = AtomicBool::new(false);

    // Copy 1: Full push
    let args1 = make_copy_args(
        addr.clone(),
        vec![src_root.to_string_lossy().into_owned(), "out".into()],
        false,
        false,
    );
    run_copy(&args1, &cancel).unwrap();

    let out_dir = dst_base.join("out");
    assert_eq!(
        hash_file_xxh3(&out_dir.join("weights.safetensors")).unwrap(),
        hash_file_xxh3(&big_path).unwrap()
    );
    let out_meta = fs::metadata(out_dir.join("weights.safetensors")).unwrap();
    assert_eq!(out_meta.mode() & 0o777, 0o750);
    assert_eq!(out_meta.mtime(), 1_700_000_000);
    assert!(out_dir.join("nested/empty_dir").is_dir());
    assert_eq!(fs::metadata(out_dir.join("empty.txt")).unwrap().len(), 0);
    assert_eq!(
        fs::read_link(out_dir.join("latest.safetensors")).unwrap(),
        PathBuf::from("weights.safetensors")
    );
    for i in 0..35 {
        assert_eq!(
            fs::read(out_dir.join(format!("nested/small_{i:02}.json"))).unwrap(),
            fs::read(src_root.join(format!("nested/small_{i:02}.json"))).unwrap()
        );
    }

    // Copy 2: --sync skips unchanged files cleanly
    let args2 = make_copy_args(
        addr.clone(),
        vec![src_root.to_string_lossy().into_owned(), "out/".into()],
        true,
        false,
    );
    // Note: pushing `src_root` into existing `out` puts `src_tree` inside `out/src_tree` if `out/` has trailing slash,
    // so re-push with trailing slash on src (`src_tree/`) to target `out` directly!
    let mut args2_fixed = args2;
    args2_fixed.paths[0] = format!("{}/", src_root.to_string_lossy());
    args2_fixed.paths[1] = "out".into();
    run_copy(&args2_fixed, &cancel).unwrap();

    // Copy 3: Mutate 1 byte in destination with SAME size & mtime, verify `--checksum` detects & repairs it!
    let dst_big = out_dir.join("weights.safetensors");
    let mut corrupted = fs::read(&dst_big).unwrap();
    corrupted[12345] ^= 0xff;
    fs::write(&dst_big, &corrupted).unwrap();
    set_mtime_path(&dst_big, 1_700_000_000, 0);
    assert_ne!(hash_file_xxh3(&dst_big).unwrap(), hash_file_xxh3(&big_path).unwrap());

    let mut args3 = make_copy_args(
        addr,
        vec![format!("{}/", src_root.to_string_lossy()), "out".into()],
        false,
        true,
    );
    args3.checksum = true;
    run_copy(&args3, &cancel).unwrap();
    assert_eq!(hash_file_xxh3(&dst_big).unwrap(), hash_file_xxh3(&big_path).unwrap());

    server_h.join().unwrap();
}

#[test]
fn test_end_to_end_stream_and_pull() {
    let tmp = TempDir::new().unwrap();
    let dst_base = tmp.path().join("server_dir");
    let pull_dir = tmp.path().join("pull_dir");
    fs::create_dir_all(&dst_base).unwrap();
    fs::create_dir_all(&pull_dir).unwrap();

    let (addr, server_h) = spawn_local_tcp_server(dst_base.clone(), 2);
    let cancel = AtomicBool::new(false);

    // 1. Stream 2.5 MiB directly to server -> `streamed.bin`
    let stream_data: Vec<u8> = (0..(2 * 1024 * 1024 + 500_000))
        .map(|i| ((i * 17 + 3) & 0xff) as u8)
        .collect();
    {
        let mut ch = ControlChannel::connect_tcp(&addr).unwrap();
        let _ = exchange_hello_initiator(&mut ch).unwrap();
        ch.send_ctrl(&CtrlMsg::PushStreamInit {
            dest: "streamed.bin".into(),
            transport: TransportKind::Tcp,
            chunk_size: 512 * 1024,
            io_mode: IoMode::Auto,
            verify: true,
        })
        .unwrap();
        assert!(matches!(ch.recv_ctrl().unwrap(), CtrlMsg::StreamReady));
        let (mut r, mut w, _g) = ch.split();
        let noop = NoopProgress;
        let stats = tcp_run_stream_sender(
            &mut r,
            &mut w,
            Cursor::new(stream_data.as_slice()),
            512 * 1024,
            true,
            &noop,
            &cancel,
        )
        .unwrap();
        assert_eq!(stats.total_bytes, stream_data.len() as u64);
    }
    assert_eq!(fs::read(dst_base.join("streamed.bin")).unwrap(), stream_data);

    // 2. Pull `streamed.bin` back from server into `pull_dir/pulled.bin`
    {
        let mut ch = ControlChannel::connect_tcp(&addr).unwrap();
        let _ = exchange_hello_initiator(&mut ch).unwrap();
        ch.send_ctrl(&CtrlMsg::PullInit {
            sources: vec!["streamed.bin".into()],
            transport: TransportKind::Tcp,
            chunk_size: 512 * 1024,
            io_mode: IoMode::Auto,
            io_threads: 2,
            verify: true,
            sync_mode: SyncMode::Overwrite,
            dry_run: false,
        })
        .unwrap();
        let (dest_is_dir, entries) = match ch.recv_ctrl().unwrap() {
            CtrlMsg::PullManifest {
                dest_is_dir,
                entries,
            } => (dest_is_dir, entries),
            other => panic!("unexpected: {other:?}"),
        };
        let pulled_path = pull_dir.join("pulled.bin");
        let dest_paths = resolve_dest_paths(
            &pulled_path.to_string_lossy(),
            dest_is_dir,
            &entries,
        )
        .unwrap();
        let plan = build_chunk_plan(&entries, &HashSet::new(), 512 * 1024);
        ch.send_ctrl(&CtrlMsg::PushPlan {
            skip_file_ids: vec![],
        })
        .unwrap();
        prepare_receiver_tree(&entries, &dest_paths, &plan.empty_file_ids, false).unwrap();
        let entry_map: HashMap<u32, _> = entries.iter().cloned().map(|e| (e.id, e)).collect();
        let (mut r, mut w, _g) = ch.split();
        let noop = NoopProgress;
        tcp_run_receiver(
            &mut r,
            &mut w,
            ReceiverSink::Files {
                entries: &entry_map,
                dest_paths: &dest_paths,
                plan: &plan,
                io_mode: IoMode::Auto,
                do_fsync: false,
            },
            &noop,
            &cancel,
        )
        .unwrap();
        finalize_receiver_dirs(&entries, &dest_paths);
    }
    assert_eq!(fs::read(pull_dir.join("pulled.bin")).unwrap(), stream_data);

    server_h.join().unwrap();
}

#[test]
fn test_scan_sources_single_file_and_dir_resolution() {
    let tmp = TempDir::new().unwrap();
    let f = tmp.path().join("model.gguf");
    fs::write(&f, b"hello").unwrap();

    let scan = scan_sources(&[f], false).unwrap();
    assert!(!scan.dest_is_dir);
    assert_eq!(scan.entries.len(), 1);

    // Non-existent dest without trailing slash -> rename
    let renamed = resolve_dest_paths(
        &tmp.path().join("renamed.gguf").to_string_lossy(),
        scan.dest_is_dir,
        &scan.entries,
    )
    .unwrap();
    assert_eq!(renamed.get(&0).unwrap(), &tmp.path().join("renamed.gguf"));

    // Existing dest dir -> place inside dir
    let existing = tmp.path().join("models_dir");
    fs::create_dir_all(&existing).unwrap();
    let inside = resolve_dest_paths(
        &existing.to_string_lossy(),
        scan.dest_is_dir,
        &scan.entries,
    )
    .unwrap();
    assert_eq!(inside.get(&0).unwrap(), &existing.join("model.gguf"));
}

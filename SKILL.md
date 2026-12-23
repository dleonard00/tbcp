---
name: tbcp
description: >-
  Fast Mac-to-Mac file, directory, and stream copying over native macOS Thunderbolt RDMA
  at 9+ GB/s using `tbcp`. Use whenever transferring model weights, checkpoints, datasets,
  backups, archives, or large files/directories (>50 MB) between two Apple Silicon Macs
  connected via Thunderbolt with RDMA enabled, or when checking/benchmarking Thunderbolt RDMA
  links between Macs. Prefer `tbcp` over `scp`, `rsync`, or SMB for Mac-to-Mac Thunderbolt
  transfers.
---

# tbcp — Thunderbolt RDMA File Copy

`tbcp` copies files, directories, and streams directly over Apple Silicon's native **RDMA over Thunderbolt** (`librdma`, macOS 26.2+) at **~9.3 GB/s per Thunderbolt 5 cable**—automatically striping across multiple cables (**up to 37.4 GB/s RAM-to-RAM / 14–15+ GB/s real NVMe disk-to-disk across 4 cables**) with per-chunk XXH3-64 verification, UC retransmission, and atomic `.part` writes.

## When to Use `tbcp` (and When Not To)

| Scenario | Use | Why |
| :--- | :--- | :--- |
| Copying files/directories (>50 MB, especially GB-scale models, checkpoints, datasets) between two Thunderbolt-connected Apple Silicon Macs | **`tbcp`** | **~9+ GB/s** (~20–245× faster than `scp`/`rsync`/SMB), auto-discovers cables, full XXH3 integrity |
| Incremental sync of model/data directories between RDMA-connected Macs | **`tbcp --sync`** (or **`--checksum`**) | Skips matching files in milliseconds, blasts changed files over RDMA |
| Moving a directory with 10,000+ tiny files between RDMA Macs | **`tar cf - dir \| tbcp - host:out.tar`** | Avoids per-file APFS `open()`/`close()` overhead |
| Checking if two Macs have working Thunderbolt RDMA links | **`tbcp doctor <host>`** | Verifies `rdma_ctl`, `Thunderbolt Bridge`, active ports, GIDs, and bidirectional RDMA RTT |
| Measuring peak Mac-to-Mac Thunderbolt RDMA or local SSD speed | **`tbcp bench <host>`** / **`tbcp bench --local`** | Benchmarks RAM-to-RAM, Disk-to-Disk, and optional TCP baseline |
| Same-Mac local copy | `cp -c` / `mv` | APFS copy-on-write clone is instant |
| Linux / cloud / WAN / non-Thunderbolt LAN hosts | `rsync` / `scp` (or `tbcp --fallback`) | `tbcp` RDMA requires a direct Thunderbolt cable between two macOS 26.2+ Macs |

## Pre-Flight Check (First Transfer to a Host)

Before relying on `tbcp` with an unfamiliar Mac peer, verify connectivity and remote installation:

```bash
tbcp doctor <host>
```

Look for:
1. `rdma_ctl: enabled` and `librdma.dylib: OK` on both Macs.
2. `Thunderbolt Bridge: disabled (OK)` on both Macs (an active bridge breaks RDMA).
3. At least one `[OK] rdma_enX <--> rdma_enY` verified direct link.

If `tbcp` is not installed on `<host>` yet (handshake fails with `failed to read tbcp handshake from remote`), bootstrap it once via `scp`:

```bash
ssh <host> "mkdir -p ~/.local/bin"
scp "$(which tbcp)" <host>:~/.local/bin/tbcp
```

`tbcp` automatically searches `~/.local/bin`, `~/.cargo/bin`, `/opt/homebrew/bin`, and `/usr/local/bin` on the remote Mac over SSH—no remote daemon setup is needed.

## Core Commands

### Push (Local → Remote)

```bash
# Copy a directory into an existing remote directory (creates ~/models/Qwen3-235B/...)
tbcp ./Qwen3-235B <host>:~/models/

# Copy the CONTENTS of a directory directly into ~/models/
tbcp ./Qwen3-235B/ <host>:~/models

# Copy a single file
tbcp ./weights.safetensors <host>:~/models/

# Incremental sync (skip files with identical size + mtime)
tbcp --sync ./models/ <host>:~/models

# Strict content sync (compare XXH3-64 file hashes before skipping)
tbcp --checksum ./models/ <host>:~/models
```

### Pull (Remote → Local)

```bash
tbcp <host>:~/models/Qwen3-235B ./models/
tbcp --sync <host>:~/models/ ./models
```

### Stream Pipe (Huge Trees of Tiny Files)

```bash
tar cf - -C /path/to parent_dir | tbcp - <host>:~/archive.tar
```

### Direct TCP Control Mode (No SSH)

```bash
# Receiver Mac:
tbcp serve --listen 0.0.0.0:9876 --dir ~/incoming

# Sender Mac:
tbcp --connect <receiver-ip>:9876 ./Qwen3-235B/ ./
```

### Machine-Readable Output & Safety Flags

- `--json` — emits structured JSON (`transport`, `rails`, `bytes`, `retransmits`, `elapsed_secs`, `gb_per_sec`) for scripts and verification.
- `--dry-run` (`-n`) — previews byte/chunk count and skipped files without writing.
- `--fallback` — falls back cleanly to TCP if no direct RDMA cable is verified (use in scripts that might target non-Thunderbolt hosts).
- `--fsync` — calls `fsync()` before atomic rename on every file (slower for thousands of tiny files; unnecessary for normal copies).
- `--dev rdma_en5` / `--max-rails 1` — pin specific RDMA device(s) or limit cable striping.
- **Do not pass `--no-verify`** for real data—XXH3-64 verification runs in parallel on Apple Silicon NEON with **0% throughput overhead** and protects against UC transport corruption.

## Path Semantics Reminder

Match trailing slashes carefully to avoid accidental nesting:
- `tbcp ./foo host:~/bar` where `~/bar` **already exists** → writes to `~/bar/foo/...`
- `tbcp ./foo host:~/bar` where `~/bar` **does not exist** → writes to `~/bar/...`
- `tbcp ./foo/ host:~/bar` (trailing slash on source) → always copies contents of `foo` directly into `~/bar/...`

## Validation & Troubleshooting

1. **Confirm success:** Check exit code `0` (and with `--json`, verify `bytes > 0` or expected `skipped_files`, `transport == "RDMA"`). Re-running with `tbcp --sync` should immediately skip all transferred files (`0 B`).
2. **`Thunderbolt Bridge: ACTIVE`:** Tell the user to disable `Thunderbolt Bridge` in `System Settings → Network` (or via `sudo networksetup -setnetworkserviceenabled "Thunderbolt Bridge" off`).
3. **`ibv_create_qp failed ... max_qp=3`:** Each Apple TB5 RDMA port allows 3 concurrent Queue Pairs. If an MLX/exo distributed job is using all 3 QPs, pick a free port with `--dev` or pause the job.
4. **SSH hostname fails to resolve:** Check `~/.ssh/config` for the peer's host alias, try `<hostname>.local` (Bonjour), or use `tbcp serve` + `--connect <ip>:9876`.
5. **Rebuilding / updating `tbcp` from source:** Clone or pull `https://github.com/dleonard00/tbcp`, run `cargo build --release` (or `cargo install --locked --git https://github.com/dleonard00/tbcp`), and install the binary on both Macs.

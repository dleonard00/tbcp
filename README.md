# tbcp

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

**Copy files between Macs at 9–15+ GB/s over Thunderbolt RDMA.**

`tbcp` is a drop-in, `scp`-style CLI for copying files, directories, and streams between two Apple Silicon Macs connected by one or more Thunderbolt cables. It uses Apple's native **RDMA over Thunderbolt** (macOS 26.2+) to bypass TCP/IP, SMB, and SSH encryption bottlenecks—transferring a 40 GB folder in ~3 seconds with full per-chunk checksum verification and zero manual network configuration.

> **Why not `scp`, `rsync`, or Finder/SMB?** Standard file-transfer tools run over TCP/IP and typically plateau around 300–500 MB/s over Thunderbolt. `tbcp` drives the Thunderbolt RDMA hardware directly, reaching **~9.3 GB/s per Thunderbolt 5 cable** and automatically striping across multiple cables (**up to 37.4 GB/s RAM-to-RAM** and **14–15+ GB/s disk-to-disk**).

---

## Quick Start

### What you need

- **Two Apple Silicon Macs** running **macOS 26.2+** (Tahoe or newer).
- **One or more Thunderbolt 5 (80 Gbps) cables** plugged directly between the two Macs *(Thunderbolt 4 also works when RDMA is enabled)*.
- **Rust** (1.88+) and **Xcode Command Line Tools** (`xcode-select --install`) to build from source.

### 1. Enable RDMA on both Macs (one-time setup)

1. Shut down the Mac, then press and hold the **Power button** until *Loading startup options* appears.
2. Select **Options**, then open **Utilities → Terminal**.
3. Run:
   ```bash
   rdma_ctl enable
   ```
4. Reboot normally.
5. Disable **Thunderbolt Bridge** on both Macs—macOS's software bridge intercepts Thunderbolt ports and blocks RDMA:
   - **GUI:** **System Settings → Network → Thunderbolt Bridge → Make Inactive**
   - **CLI:**
     ```bash
     sudo networksetup -setnetworkserviceenabled "Thunderbolt Bridge" off
     ```

*(You do **not** need to configure IP addresses on the Thunderbolt interfaces—`tbcp` automatically discovers connected cables over IPv6 link-local addresses, or uses your existing `/30` IPv4 subnets if you already have them.)*

### 2. Install `tbcp` on both Macs

**With Cargo:**

```bash
cargo install --locked --git https://github.com/dleonard00/tbcp
```

**Or build from source:**

```bash
git clone https://github.com/dleonard00/tbcp.git
cd tbcp
cargo build --release
mkdir -p ~/.local/bin
cp target/release/tbcp ~/.local/bin/tbcp
```

Make sure `~/.cargo/bin` or `~/.local/bin` is in your `PATH`, and install the binary on your second Mac as well. If you already have **Remote Login (SSH)** enabled on the second Mac (**System Settings → General → Sharing → Remote Login**), you can bootstrap it with a single `scp`:

```bash
ssh other-mac.local "mkdir -p ~/.local/bin"
scp "$(which tbcp)" other-mac.local:~/.local/bin/tbcp
```

*(Prefer not to use SSH? See [Direct TCP Mode (No SSH)](#direct-tcp-mode-no-ssh) below.)*

### 3. Verify your Thunderbolt link

Run `tbcp doctor` against your peer Mac (`other-mac.local` can be any Bonjour hostname, `user@host`, `~/.ssh/config` alias, or LAN IP—SSH is only used for the tiny control handshake while bulk data travels directly over Thunderbolt):

```bash
tbcp doctor other-mac.local
```

When everything is ready, you'll see your verified cable(s) at the bottom:

```text
=== Verified Direct RDMA Links ===
  [OK] rdma_en5:gid[1] (fe80::...)  <-->  rdma_en5:gid[1] (fe80::...)  |  80 Gbps  |  RTT 12 us

  Ready: 1 direct RDMA rail(s), 80 Gbps aggregate physical bandwidth.
```

### 4. Copy files

```bash
# Push a folder to the other Mac
tbcp ./my-project/ other-mac.local:~/Downloads/

# Push a single file
tbcp ./video.mov other-mac.local:~/Movies/

# Pull a folder back to this Mac
tbcp other-mac.local:~/datasets/training/ ./training/
```

---

## Common Workflows

### Push & Pull with Trailing-Slash Semantics

`tbcp` follows familiar `cp -R` / `rsync` path rules:

- `tbcp ./foo other-mac.local:~/bar` — if `~/bar` **already exists**, copies into `~/bar/foo/...`; if `~/bar` **does not exist**, creates `~/bar/...`.
- `tbcp ./foo/ other-mac.local:~/bar` *(trailing slash on source)* — always copies the **contents** of `foo` directly into `~/bar/...`.

### Incremental Sync

Skip files that are already up to date on the destination:

```bash
# Fast sync: skip files with matching size & modification time
tbcp --sync ./models/ other-mac.local:~/models/

# Content-verified sync: compare XXH3-64 file hashes before skipping
tbcp --checksum ./models/ other-mac.local:~/models/

# Preview what would be transferred without writing anything
tbcp --sync --dry-run ./models/ other-mac.local:~/models/
```

### Thousands of Tiny Files (Stream Mode)

For source trees with tens of thousands of tiny files (like `node_modules` or large Git checkouts), piping `tar` into `tbcp -` avoids per-file filesystem overhead:

```bash
tar cf - ./my-repo | tbcp - other-mac.local:~/my-repo.tar
```

### Direct TCP Mode (No SSH)

If you don't want to enable SSH / Remote Login, start a listener on the receiving Mac and connect directly by LAN IP or Bonjour name:

```bash
# On the receiving Mac:
tbcp serve --listen 0.0.0.0:9876 --dir ~/incoming

# On the sending Mac:
tbcp --connect other-mac.local:9876 ./my-project/ ./
```

*(Note: `tbcp serve` uses an unauthenticated TCP control channel—use it only on trusted local networks.)*

### Fallback for Non-Thunderbolt Hosts

In scripts that may talk to Macs without a direct Thunderbolt cable, pass `--fallback` to drop back cleanly to TCP:

```bash
tbcp --fallback ./archive.tar remote-mac.local:~/backups/
```

### Diagnostics & Benchmarking

```bash
# Inspect local RDMA devices, capabilities, and GIDs
tbcp devices

# Check local RDMA readiness only (no peer Mac needed)
tbcp doctor

# Benchmark local NVMe SSD sequential read/write ceiling
tbcp bench --local --size 2G

# Benchmark Mac-to-Mac RDMA (RAM-to-RAM, Disk-to-Disk, and TCP comparison)
tbcp bench other-mac.local --size 4G --disk --compare-tcp
```

---

## Measured Performance

### Multi-Cable Striping Scaling (Mac Studio ↔ Mac Studio, 1–4× TB5 cables, 16 GiB)

| Rails | Physical Link | RAM-to-RAM | Scaling | Disk-to-Disk | Per-Rail RAM Split |
| :---: | :---: | :---: | :---: | :---: | :--- |
| **1** | 80 Gbps | **9.38 GB/s** | 1.00× | **9.31 GB/s** | `9.38 GB/s` |
| **2** | 160 Gbps | **18.77 GB/s** | 2.00× | **14.77 GB/s** | `9.38, 9.38 GB/s` |
| **3** | 240 Gbps | **28.16 GB/s** | 3.00× | **14.59 GB/s** | `9.39, 9.39, 9.39 GB/s` |
| **4** | 320 Gbps | **37.44 GB/s** | **3.99×** | **14.83 GB/s** | `9.36, 9.36, 9.36, 9.36 GB/s` |

*(All runs: 0 retransmits, full XXH3-64 per-chunk verification. 4-rail RAM reaches 93.6% of the 320 Gbps physical line rate; 2+ rails saturate the internal Apple NVMe SSD's ~14.8 GB/s sustained write ceiling.)*

### Real-World Transfers & Baselines

| Workload | Speed | Notes |
| :--- | :---: | :--- |
| **4-Rail Directory Push** (43.3 GB multi-file model directory, Mac Studio ↔ Mac Studio) | **14.20 GB/s** | 3.05s total across 4× TB5 cables, 0 retransmits |
| **4-Rail Push / Pull** (9.33 GB, 39 files, SHA-256 verified) | **15.44 / 13.94 GB/s** | 0.60s push (19.1 GB/s peak) / 0.67s pull, 100% SHA-256 match |
| **1-Rail Push / Pull** (9.33 GB, Mac Studio ↔ MacBook Pro) | **8.94 / 9.36 GB/s** | Plug-and-play IPv6 link-local `fe80::`, 100% SHA-256 match |
| **XXH3-64 verification overhead** (`--no-verify` vs default) | **0.00 GB/s** | Parallel NEON XXH3 matches unverified throughput (9.37 vs 9.37 GB/s) |
| **SSH / TCP baseline** (`--compare-tcp`, 1× TB5 host) | **0.04 GB/s** | **~245× slower** than 1-rail `tbcp` over Thunderbolt RDMA |

---

## Key Features

- **Plug-and-play cable & port discovery:** Probes active `rdma_en*` ports on both Macs (matching `/30` IPv4 subnets first, then IPv6 link-local `fe80::` and native GIDs) and verifies bidirectional RDMA traffic before transferring data.
- **Automatic multi-cable striping:** Plug in 2, 3, or 4 Thunderbolt cables between two Macs and `tbcp` automatically discovers and stripes chunks across all of them.
- **Data integrity by default:** Every chunk is verified end-to-end with parallel **XXH3-64** checksums (0% measurable speed penalty on Apple Silicon), missing or corrupted frames are automatically retransmitted over Apple's Unreliable Connection (UC) transport, and files are written to temporary `.part` files before atomic rename.
- **Fast on both huge files and mixed directories:** Large files use `F_PREALLOCATE` + `F_NOCACHE` + parallel `pread`/`pwrite` workers directly into 16 KiB-aligned RDMA buffers; small files are packed into batched RDMA frames so directories full of JSON/config files don't stall on per-file round-trips.
- **Zero runtime dependencies:** Compiles to a single ~1.8 MB native `arm64` binary that dynamically loads `/usr/lib/librdma.dylib` via `dlopen`.

---

## Options & Tuning Flags

| Flag | Default | Purpose |
| :--- | :--- | :--- |
| `--sync`, `-u` | off | Skip files with matching size and modification time |
| `--checksum` | off | Skip files with matching XXH3-64 content hash |
| `--dry-run`, `-n` | off | Preview transfer size and skipped files without writing |
| `--fallback` | off | Fall back to TCP if no direct RDMA cable is found |
| `--tcp` | off | Force TCP data plane instead of RDMA |
| `--connect <HOST:PORT>` | — | Connect to a running `tbcp serve` instance instead of using SSH |
| `--chunk-size <SIZE>` | `1M` | Wire chunk size (`512K`, `1M`, `2M`; `1M` keeps 14 in-flight WRs in Apple's 4096-MTU ring) |
| `--window <N>` | auto | Max in-flight RDMA chunks per rail |
| `--max-rails <N>` | all | Limit the number of striped RDMA cables |
| `--dev <rdma_enX,...>` | auto | Restrict to specific local RDMA device(s) |
| `--gid-index <N>` | auto | Override GID table index |
| `--io <auto\|direct\|buffered>` | `auto` | `auto` uses `F_NOCACHE` for large writes and buffered reads |
| `--io-threads <N>` | `4` | Parallel disk I/O + XXH3 worker threads |
| `--fsync` | off | Call `fsync()` before atomic rename on every file |
| `--no-verify` | off | Skip per-chunk XXH3 verification *(benchmarking only)* |
| `--remote-bin <PATH>` | `tbcp` | Path to `tbcp` on the remote Mac over SSH |
| `--ssh-opt <OPT>` | — | Extra `-o` options passed to `ssh` (repeatable) |
| `--json` | off | Emit machine-readable JSON output (`cp`, `bench`, `doctor`, `devices`) |
| `-q`, `--quiet` | off | Suppress progress output |
| `-v`, `--verbose` | off | Print verbose diagnostics to stderr |

---

## Troubleshooting

- **`Thunderbolt Bridge: ACTIVE` in `tbcp doctor`:** Disable `Thunderbolt Bridge` in **System Settings → Network** on both Macs (or run `sudo networksetup -setnetworkserviceenabled "Thunderbolt Bridge" off`).
- **`Connection refused` when using SSH:** Enable **Remote Login** on the target Mac under **System Settings → General → Sharing → Remote Login**, or use [Direct TCP Mode](#direct-tcp-mode-no-ssh) instead.
- **`failed to read tbcp handshake from remote`:** Ensure `tbcp` is installed on the remote Mac in `~/.local/bin`, `~/.cargo/bin`, `/opt/homebrew/bin`, or `/usr/local/bin` (or pass `--remote-bin /path/to/tbcp`). Also ensure your remote shell startup scripts (`.zshrc`, `.bashrc`) do not print text to stdout on non-interactive SSH logins.
- **`ibv_create_qp failed ... max_qp=3`:** Each Apple Thunderbolt RDMA port allows 3 concurrent Queue Pairs. If a distributed compute job (e.g. MLX / exo) is holding all 3 QPs on that port, pause the job or pick another port with `--dev`.
- **No direct cable verified:** Run `tbcp doctor <host> -v` to inspect active ports and probe results on both Macs, check that the cable is plugged directly between the two Macs (not through a dock/hub), or pass `--fallback` to transfer over TCP.

---

## AI Coding Agent Skill (Optional)

If you use AI coding agents (Antigravity, Codex, etc.), this repo includes [SKILL.md](./SKILL.md) so agents know when and how to invoke `tbcp` instead of `scp`/`rsync`:

```bash
mkdir -p ~/.agents/skills/tbcp
cp SKILL.md ~/.agents/skills/tbcp/SKILL.md
```

---

## Architecture Notes

1. **Control plane (`src/control.rs`, `src/protocol.rs`):** Length-prefixed binary/JSON framing over `ssh -T` stdio (or raw TCP in `serve` mode). Handles capability handshake, deterministic manifest sync (`O(files)` instead of `O(chunks)`), compact binary ACK/credit replenishment, and NACK retransmit requests.
2. **Zero-copy RDMA data plane (`csrc/rdma_shim.c`, `src/transfer.rs`):**
   - Dynamically loads `/usr/lib/librdma.dylib` via `dlopen` so the binary stays portable across macOS SDKs.
   - Allocates 16 KiB-aligned slot rings packed into Memory Regions strictly `<= max_mr_size` (~15.6 MiB), requesting `max_send_wr = max_recv_wr = 4095` to unlock Apple `thunderboltrdma`'s full 4096-descriptor (4 KiB MTU) hardware ring (~15 MiB concurrent in-flight capacity per QP).
   - Uses one UC Queue Pair per verified cable (`IBV_WR_SEND`, 1 SGE) with fixed-size wire frames (avoiding a `thunderboltrdma` RQ descriptor leak when `send_len < recv_len`) and a 32-byte trailing `ChunkFooter` (`magic`, `flags`, `chunk_id`, `payload_len`, `xxh3_64`), keeping payload byte 0 strictly 16 KiB-aligned for `F_NOCACHE` `pread`/`pwrite`.
   - The receiver keeps a spare registered buffer pool beyond the hardware RQ depth so arrived slots are swapped out of the RQ in `< 1 µs` while disk writer threads flush to NVMe in parallel.
3. **Reliability over UC:** Corrupted frames or XXH3 mismatches trigger an immediate NACK; silent drops trigger a 150 ms gap/silence NACK. The sender transparently re-reads and retransmits missing chunks by offset.

---

## License

[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE) ([the-shop/mitnc](https://github.com/the-shop/mitnc)).

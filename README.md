# tbcp

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

A drop-in, `scp`-style command-line tool for copying files, folders, and data streams between two Apple Silicon Macs at **9–15+ GB/s** over Thunderbolt. It uses Apple's native direct memory-to-memory transfers over Thunderbolt (**RDMA**, introduced in macOS 26.2) to bypass standard networking and encryption bottlenecks—moving a 43 GB folder in ~3 seconds with full data verification and zero manual network configuration. It works on any two Thunderbolt-connected Apple Silicon Macs and scales linearly on **dual Apple M5 Ultra Mac Studios linked directly with up to four Thunderbolt 5 cables**.

## Performance at a Glance

![tbcp Performance Comparison](docs/performance.svg)

All comparisons below were measured on the same **dual Apple M5 Ultra Mac Studios** over a direct **Thunderbolt 5** link. Even over direct Thunderbolt 5 IP networking (already much faster than typical Wi-Fi or Ethernet), tuned `rsync` tops out around **0.50 GB/s**, `scp` around **0.95 GB/s**, and unencrypted raw TCP around **2.03 GB/s**. `tbcp` bypasses the networking stack completely—reaching **9.31 GB/s disk-to-disk on a single cable** (**9.8x faster than `scp`**) and automatically striping across multiple cables to saturate Apple's internal SSD (**14.83 GB/s** disk-to-disk, **37.44 GB/s** memory-to-memory across four cables).

| Method / Workload | Speed | vs Best Alternative |
| --- | ---: | --- |
| **Tuned `rsync` over Thunderbolt 5 IP** *(8 GiB folder / file, `-aW`, AES-GCM, no compression)* | 0.50 / 0.46 GB/s | Common encrypted sync baseline |
| **`scp` over Thunderbolt 5 IP** *(8 GiB file / folder, no compression)* | 0.95 / 0.93 GB/s | Standard drop-in copy baseline |
| **Unencrypted Raw TCP over Thunderbolt 5 IP** *(8 GiB disk / 16 GiB memory)* | 2.03 / 1.86 GB/s | Fastest zero-encryption TCP ceiling |
| **`tbcp` — 1 Cable** *(16 GiB memory / disk, 80 Gbps link)* | **9.38 / 9.31 GB/s** | **9.8x faster than `scp`** · **4.6x faster than raw TCP** |
| **`tbcp` — 2 Cables** *(16 GiB memory / disk, 160 Gbps link)* | **18.77 / 14.77 GB/s** | **2.00x** memory scaling · saturates internal SSD |
| **`tbcp` — 3 Cables** *(16 GiB memory / disk, 240 Gbps link)* | **28.16 / 14.59 GB/s** | **3.00x** memory scaling · balanced across 3 cables |
| **`tbcp` — 4 Cables** *(16 GiB memory / disk, 320 Gbps link)* | **37.44 / 14.83 GB/s** | **15.6x faster than `scp`** · **20.1x faster than raw TCP (memory)** |
| **Real 4-Cable Folder Push** *(43.3 GB multi-file directory)* | **14.20 GB/s** | **3.05 s total** (**28.4x faster than `rsync`**, 0 retransmits) |
| **Real 4-Cable Push / Pull** *(9.33 GB, 39 files)* | **15.44 / 13.94 GB/s** | **0.60 s** push / **0.67 s** pull · 100% SHA-256 match |
| **Integrity Checksum Overhead** *(default vs `--no-verify`)* | **0.00 GB/s** | Parallel checksums match unverified speed (9.37 vs 9.37 GB/s) |

## What `tbcp` Accomplishes

- **Saturates Thunderbolt 5 and Apple SSDs:** Copies multi-gigabyte projects, media libraries, datasets, and AI model weights at full hardware speed—reaching **9.3 GB/s** over a single cable and **14–15+ GB/s** real disk-to-disk over two to four cables.
- **Zero manual network setup:** Automatically discovers directly connected Thunderbolt cables on both Macs and verifies two-way transfers before copying—no manual IP address configuration required.
- **Automatic multi-cable striping:** Plug in 2, 3, or 4 Thunderbolt cables between two Macs and `tbcp` automatically spreads data evenly across every active link.
- **Verified data integrity with zero speed penalty:** Checks every transferred chunk with fast parallel checksums (`XXH3-64`), automatically resends any dropped or corrupted chunk, and writes to temporary `.part` files before atomically renaming on completion.
- **Familiar drop-in workflow:** Uses `scp`-style syntax, supports incremental syncing (`--sync` and `--checksum`), stream piping for directories with thousands of tiny files, a no-SSH direct server mode (`tbcp serve`), and automatic TCP fallback (`--fallback`).

## How It Achieves These Speeds

- **Direct Memory-to-Memory Transfers:** Instead of routing files through macOS's standard TCP/IP networking stack, file-sharing daemons, and SSH encryption, `tbcp` uses Apple's native Thunderbolt direct-memory library (`/usr/lib/librdma.dylib`) to move data directly between memory buffers on both Macs. SSH (or a direct TCP socket) is only used for the tiny startup handshake and file list.
- **Overlapped Disk & Wire Pipelining:** Keeps multiple memory buffers in flight simultaneously per cable while parallel worker threads read from and write directly to the internal SSD (bypassing unnecessary OS cache copies on large files). Large files stream continuously without waiting on disk writes, while small files are packed together into shared transfers so directories full of small config or code files don't stall on per-file round-trips.
- **Lightweight Reliability Layer:** Apple's Thunderbolt direct-memory hardware uses an ultra-fast, non-retransmitting connection mode. `tbcp` adds fast parallel checksums on every chunk (which run with zero measurable slowdown on Apple Silicon) and automatically requests retransmissions if a chunk is ever missed or corrupted.
- **Single Portable Native Binary:** Written in Rust with a minimal C shim that loads macOS's built-in driver at runtime, compiling to a single ~1.8 MB native Apple Silicon binary with zero external runtime dependencies.

<details>
<summary>Technical details for systems engineers</summary>

- **Control plane (`src/control.rs`, `src/protocol.rs`):** Length-prefixed binary/JSON framing over `ssh -T` stdio (or raw TCP in `serve` mode) handles capability negotiation, `O(files)` manifest sync, compact binary credit replenishment, and retransmit requests.
- **Zero-copy RDMA data plane (`csrc/rdma_shim.c`, `src/transfer.rs`):** Dynamically loads `/usr/lib/librdma.dylib` via `dlopen`, packs 16 KiB-aligned slot rings into Memory Regions strictly `<= max_mr_size` (~15.6 MiB), and requests `max_send_wr = max_recv_wr = 4095` to unlock Apple `thunderboltrdma`'s full 4096-descriptor (4 KiB MTU) hardware ring (~15 MiB concurrent in-flight capacity per Queue Pair).
- **Wire framing & receiver pool:** Uses one Unreliable Connection (UC) Queue Pair per verified cable (`IBV_WR_SEND`, 1 SGE) with fixed-size wire frames (avoiding a `thunderboltrdma` receive-queue descriptor leak when `send_len < recv_len`) and a trailing 32-byte `ChunkFooter` (`magic`, `flags`, `chunk_id`, `payload_len`, `xxh3_64`), keeping payload byte 0 strictly 16 KiB-aligned for `F_NOCACHE` `pread`/`pwrite`. A spare registered receiver buffer pool swaps completed slots out in `< 1 µs` while disk writer threads flush to storage in parallel.
- **Retransmission:** Corrupted frames or checksum mismatches trigger an immediate negative acknowledgement (NACK); silent drops trigger a 150 ms gap/silence NACK, and the sender re-reads and retransmits missing chunks by offset.

</details>

## Getting Started

### Requirements

- **Two Apple Silicon Macs** running **macOS 26.2+** (Tahoe or newer).
- **One to four Thunderbolt 5 (80 Gbps) cables** plugged directly between the two Macs *(Thunderbolt 4 also works when direct memory transfers are enabled)*.
- **Rust 1.88+** and **Xcode Command Line Tools** (`xcode-select --install`) to build from source.

### 1. One-Time macOS Setup (Both Macs)

1. Shut down the Mac, then press and hold the **Power button** until *Loading startup options* appears.
2. Open **Options → Utilities → Terminal**, run:
   ```bash
   rdma_ctl enable
   ```
3. Reboot normally.
4. Disable **Thunderbolt Bridge** on both Macs—macOS's software bridge intercepts Thunderbolt ports and blocks direct memory transfers:
   - **System Settings:** **Network → Thunderbolt Bridge → Make Inactive**
   - **Or via Terminal:**
     ```bash
     sudo networksetup -setnetworkserviceenabled "Thunderbolt Bridge" off
     ```

### 2. Install `tbcp` on Both Macs

```bash
# Install directly with Cargo
cargo install --locked --git https://github.com/dleonard00/tbcp

# Or build from source
git clone https://github.com/dleonard00/tbcp.git
cd tbcp && cargo build --release
mkdir -p ~/.local/bin && cp target/release/tbcp ~/.local/bin/tbcp
```

Ensure `~/.cargo/bin` or `~/.local/bin` is on your `PATH`. If **Remote Login (SSH)** is enabled on your second Mac (**System Settings → General → Sharing → Remote Login**), you can copy the binary over once to bootstrap it:

```bash
ssh other-mac.local "mkdir -p ~/.local/bin"
scp "$(which tbcp)" other-mac.local:~/.local/bin/tbcp
```

### 3. Verify Your Thunderbolt Links

```bash
tbcp doctor other-mac.local
```

Replace `other-mac.local` with your peer Mac's Bonjour name, `user@host`, SSH alias, or local IP address. When ready, you will see your verified direct cable(s):

```text
=== Verified Direct RDMA Links ===
  [OK] rdma_en5:gid[1] (fe80::...)  <-->  rdma_en5:gid[1] (fe80::...)  |  80 Gbps  |  RTT 12 us

  Ready: 1 direct RDMA rail(s), 80 Gbps aggregate physical bandwidth.
```

### 4. Everyday Usage

```bash
# Push a folder or single file to the other Mac
tbcp ./my-project/ other-mac.local:~/Downloads/
tbcp ./video.mov other-mac.local:~/Movies/

# Pull a folder back to this Mac
tbcp other-mac.local:~/datasets/training/ ./training/

# Incremental sync (skip unchanged files by size + timestamp, or verify content hashes)
tbcp --sync ./models/ other-mac.local:~/models/
tbcp --checksum ./models/ other-mac.local:~/models/
tbcp --sync --dry-run ./models/ other-mac.local:~/models/

# Thousands of tiny files (e.g. Git repos or node_modules): stream through tar
tar cf - ./my-repo | tbcp - other-mac.local:~/my-repo.tar

# Benchmark your Thunderbolt links and internal SSD
tbcp bench other-mac.local --size 4G --disk --compare-tcp
tbcp bench --local --size 2G
```

**Trailing-slash rule:** Just like `cp -R` and `rsync`, `tbcp ./foo host:~/bar` copies into `~/bar/foo/` if `~/bar` already exists, while `tbcp ./foo/ host:~/bar` (with a trailing slash) always copies the *contents* of `foo` directly into `~/bar/`.

**Don't want to use SSH?** Start a listener on the receiving Mac (`tbcp serve --listen 0.0.0.0:9876 --dir ~/incoming`) and send with `tbcp --connect other-mac.local:9876 ./my-project/ ./` *(trusted local networks only—unauthenticated control channel)*. For scripts that may target Macs without a Thunderbolt cable, add `--fallback` to drop back cleanly to TCP.

<details>
<summary>All CLI options & tuning flags</summary>

| Flag | Default | Purpose |
| --- | --- | --- |
| `--sync`, `-u` | off | Skip files with matching size and modification time |
| `--checksum` | off | Skip files with matching `XXH3-64` content hash |
| `--dry-run`, `-n` | off | Preview transfer size and skipped files without writing |
| `--fallback` | off | Fall back to TCP if no direct Thunderbolt link is found |
| `--tcp` | off | Force TCP data plane instead of direct Thunderbolt transfers |
| `--connect <HOST:PORT>` | — | Connect to a running `tbcp serve` listener instead of SSH |
| `--chunk-size <SIZE>` | `1M` | Transfer chunk size (`512K`, `1M`, `2M`) |
| `--window <N>` | auto | Maximum in-flight chunks per cable |
| `--max-rails <N>` | all | Limit the number of striped Thunderbolt cables |
| `--dev <rdma_enX,...>` | auto | Restrict to specific local Thunderbolt device(s) |
| `--gid-index <N>` | auto | Override hardware address table index |
| `--io <auto\|direct\|buffered>` | `auto` | `auto` uses uncached direct writes for large files and buffered reads |
| `--io-threads <N>` | `4` | Parallel disk I/O and checksum worker threads |
| `--fsync` | off | Flush each file to disk (`fsync`) before atomic rename |
| `--no-verify` | off | Skip per-chunk checksum verification *(benchmarking only)* |
| `--remote-bin <PATH>` | `tbcp` | Path to `tbcp` on the remote Mac over SSH |
| `--ssh-opt <OPT>` | — | Extra `-o` options passed to `ssh` (repeatable) |
| `--json` | off | Emit machine-readable JSON output (`cp`, `bench`, `doctor`, `devices`) |
| `-q`, `--quiet` | off | Suppress progress output |
| `-v`, `--verbose` | off | Print verbose diagnostics to stderr |

</details>

<details>
<summary>Troubleshooting common setup issues</summary>

- **`Thunderbolt Bridge: ACTIVE` in `tbcp doctor`:** Disable `Thunderbolt Bridge` in **System Settings → Network** on both Macs (or run `sudo networksetup -setnetworkserviceenabled "Thunderbolt Bridge" off`).
- **`Connection refused` over SSH:** Enable **Remote Login** on the target Mac (**System Settings → General → Sharing → Remote Login**), or use `tbcp serve` + `--connect`.
- **`failed to read tbcp handshake from remote`:** Ensure `tbcp` is installed on the remote Mac in `~/.local/bin`, `~/.cargo/bin`, `/opt/homebrew/bin`, or `/usr/local/bin` (or pass `--remote-bin`), and verify that remote shell startup files (`.zshrc` / `.bashrc`) do not print text on non-interactive SSH logins.
- **`ibv_create_qp failed ... max_qp=3`:** Each Apple Thunderbolt port supports 3 concurrent direct-memory connections. If a distributed AI workload is holding all 3 on a port, pause it or pick another port with `--dev`.
- **No direct cable verified:** Run `tbcp doctor <host> -v` to inspect active ports on both Macs, confirm the cable is plugged directly between the Macs (not through a dock or hub), or pass `--fallback` to use TCP.

</details>

## AI Coding Agent Skill (Optional)

If you use an AI coding assistant that supports **agent skills**—reusable Markdown instruction files that teach an assistant when and how to invoke local tools automatically—this repository includes [`SKILL.md`](SKILL.md) so agents prefer `tbcp` over `scp` or `rsync` for Thunderbolt-connected Macs:

```bash
mkdir -p ~/.agents/skills/tbcp
cp SKILL.md ~/.agents/skills/tbcp/SKILL.md
```

## License

[MIT + NO CLAUDE License (MITNC-1.0)](LICENSE) ([the-shop/mitnc](https://github.com/the-shop/mitnc)).

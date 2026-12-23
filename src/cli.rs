use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::protocol::{IoMode, SyncMode};

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CliIoMode {
    Auto,
    Direct,
    Buffered,
}

impl From<CliIoMode> for IoMode {
    fn from(v: CliIoMode) -> Self {
        match v {
            CliIoMode::Auto => IoMode::Auto,
            CliIoMode::Direct => IoMode::Direct,
            CliIoMode::Buffered => IoMode::Buffered,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "tbcp",
    version,
    about = "Blazing-fast file copy over macOS Thunderbolt RDMA",
    long_about = "Copy files and directories at SSD/wire speed between RDMA-over-Thunderbolt Macs.\n\n\
Examples:\n  \
  tbcp ./my-folder/ mac2.local:~/Downloads/\n  \
  tbcp mac2.local:~/archive.tar ./\n  \
  tar cf - ./repo | tbcp - mac2.local:~/repo.tar\n  \
  tbcp doctor mac2.local\n  \
  tbcp bench mac2.local --size 4G --disk --compare-tcp"
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Copy files or directories (also the default when no subcommand is given)
    Cp(CopyArgs),
    /// Check RDMA readiness locally and verify Thunderbolt cables to a peer Mac
    Doctor(DoctorArgs),
    /// Benchmark RDMA RAM-to-RAM, Disk-to-Disk, TCP, or local SSD throughput
    Bench(BenchArgs),
    /// List local RDMA devices, capabilities, and GIDs
    Devices(DevicesArgs),
    /// Run a tbcp receiver/server (used automatically over SSH or manually over TCP)
    Serve(ServeArgs),
}

#[derive(Args, Debug, Clone)]
pub struct ConnOpts {
    /// Force specific local RDMA device(s), comma-separated (e.g. rdma_en2,rdma_en3)
    #[arg(long, value_delimiter = ',')]
    pub dev: Option<Vec<String>>,

    /// Maximum number of RDMA cables to stripe across (default: all discovered links)
    #[arg(long)]
    pub max_rails: Option<usize>,

    /// Override RDMA GID table index (default: auto)
    #[arg(long)]
    pub gid_index: Option<u16>,

    /// Direct TCP control server address (e.g. 192.0.2.10:9876), bypassing SSH
    #[arg(long)]
    pub connect: Option<String>,

    /// Path to `tbcp` binary on remote host when bootstrapping via SSH
    #[arg(long, default_value = "tbcp")]
    pub remote_bin: String,

    /// Extra `-o` options passed to `ssh` (repeatable)
    #[arg(long = "ssh-opt")]
    pub ssh_opts: Vec<String>,

    /// Per-pair RDMA probe timeout in milliseconds during port discovery
    #[arg(long, default_value_t = 35)]
    pub probe_timeout_ms: u64,
}

#[derive(Args, Debug, Clone)]
pub struct CopyArgs {
    #[command(flatten)]
    pub conn: ConnOpts,

    /// Wire chunk size (e.g. 512K, 1M, 2M; default 1M fits 14+ in-flight WRs in Apple's 4096-MTU ring)
    #[arg(long, default_value = "1M")]
    pub chunk_size: String,

    /// Max in-flight RDMA chunks per rail (default: auto based on chunk size)
    #[arg(long)]
    pub window: Option<u32>,

    /// Disk I/O mode: auto (F_NOCACHE large writes, buffered reads), direct, or buffered
    #[arg(long, value_enum, default_value_t = CliIoMode::Auto)]
    pub io: CliIoMode,

    /// Number of parallel disk reader/writer + XXH3 threads
    #[arg(long, default_value_t = 4)]
    pub io_threads: usize,

    /// Skip destination files whose size and mtime already match
    #[arg(short = 'u', long)]
    pub sync: bool,

    /// Skip destination files whose XXH3-64 checksum already matches (implies --sync)
    #[arg(long)]
    pub checksum: bool,

    /// Skip per-chunk XXH3 checksum verification (faster peak bench, NOT recommended for real data)
    #[arg(long)]
    pub no_verify: bool,

    /// Call fsync() before atomic rename on every written file
    #[arg(long)]
    pub fsync: bool,

    /// Fall back to TCP data plane if no direct RDMA link is found
    #[arg(long)]
    pub fallback: bool,

    /// Force TCP data plane instead of RDMA
    #[arg(long)]
    pub tcp: bool,

    /// Show what would be transferred without copying data
    #[arg(short = 'n', long)]
    pub dry_run: bool,

    /// Emit final transfer statistics as JSON on stdout
    #[arg(long)]
    pub json: bool,

    /// Suppress progress output
    #[arg(short = 'q', long)]
    pub quiet: bool,

    /// Verbose diagnostics on stderr
    #[arg(short = 'v', long)]
    pub verbose: bool,

    /// Accepted for scp/rsync muscle memory (directories are always copied recursively)
    #[arg(short = 'r', short_alias = 'a', hide = true)]
    pub _recursive: bool,

    /// Source path(s) followed by destination (`[user@]host:path` or local path; `-` for stdin)
    #[arg(required = true, num_args = 2..)]
    pub paths: Vec<String>,
}

impl CopyArgs {
    pub fn sync_mode(&self) -> SyncMode {
        if self.checksum {
            SyncMode::Checksum
        } else if self.sync {
            SyncMode::Update
        } else {
            SyncMode::Overwrite
        }
    }
}

#[derive(Args, Debug, Clone)]
pub struct DoctorArgs {
    #[command(flatten)]
    pub conn: ConnOpts,

    /// Optional remote SSH host (e.g. mac2 or user@mac2) to probe RDMA cables against
    pub host: Option<String>,

    /// Emit diagnostic report as JSON
    #[arg(long)]
    pub json: bool,

    /// Verbose probe logs
    #[arg(short = 'v', long)]
    pub verbose: bool,
}

#[derive(Args, Debug, Clone)]
pub struct BenchArgs {
    #[command(flatten)]
    pub conn: ConnOpts,

    /// Remote SSH host (omit when using --local or --connect)
    pub host: Option<String>,

    /// Benchmark local SSD sequential read/write speeds only (no peer Mac needed)
    #[arg(long)]
    pub local: bool,

    /// Total bytes to transfer in each benchmark run (e.g. 2G, 4G, 8G)
    #[arg(long, default_value = "4G")]
    pub size: String,

    /// Wire chunk size (e.g. 512K, 1M, 2M)
    #[arg(long, default_value = "1M")]
    pub chunk_size: String,

    /// Max in-flight RDMA chunks per rail
    #[arg(long)]
    pub window: Option<u32>,

    /// Also run Disk-to-Disk RDMA benchmark (temp file on both Macs)
    #[arg(long)]
    pub disk: bool,

    /// Also benchmark TCP transfer over the control channel for side-by-side comparison
    #[arg(long)]
    pub compare_tcp: bool,

    /// Disk I/O mode for --disk / --local benchmarks
    #[arg(long, value_enum, default_value_t = CliIoMode::Auto)]
    pub io: CliIoMode,

    /// Parallel I/O & hashing threads
    #[arg(long, default_value_t = 4)]
    pub io_threads: usize,

    /// Skip XXH3 verification during benchmark
    #[arg(long)]
    pub no_verify: bool,

    /// Emit JSON results
    #[arg(long)]
    pub json: bool,

    /// Verbose diagnostics
    #[arg(short = 'v', long)]
    pub verbose: bool,
}

#[derive(Args, Debug, Clone)]
pub struct DevicesArgs {
    /// Emit JSON
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ServeArgs {
    /// Serve a single session over stdin/stdout (used internally by SSH bootstrap)
    #[arg(long)]
    pub stdio: bool,

    /// Listen on a TCP address for direct non-SSH clients (e.g. 0.0.0.0:9876)
    #[arg(long, default_value = "0.0.0.0:9876")]
    pub listen: String,

    /// Base directory for relative destination paths in TCP listen mode
    #[arg(long)]
    pub dir: Option<String>,

    /// Exit after serving one client connection in TCP listen mode
    #[arg(long)]
    pub once: bool,

    /// Call fsync() on written files
    #[arg(long)]
    pub fsync: bool,

    /// Verbose diagnostics on stderr
    #[arg(short = 'v', long)]
    pub verbose: bool,
}

/// Parses raw OS args so `tbcp ./src mac2:~/dst` works without typing `tbcp cp`.
pub fn parse_cli() -> Cli {
    let raw: Vec<String> = std::env::args().collect();
    if raw.len() >= 2 {
        let first = raw[1].as_str();
        let is_subcmd_or_meta = matches!(
            first,
            "cp" | "doctor" | "bench" | "devices" | "serve" | "help" | "-h" | "--help" | "-V" | "--version"
        );
        if !is_subcmd_or_meta {
            let mut rewritten = Vec::with_capacity(raw.len() + 1);
            rewritten.push(raw[0].clone());
            rewritten.push("cp".to_string());
            rewritten.extend_from_slice(&raw[1..]);
            return Cli::parse_from(rewritten);
        }
    }
    Cli::parse_from(raw)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathSpec {
    Local(String),
    Remote { host: String, path: String },
    Stdin,
}

/// Parses a single path spec: `-`, `[user@]host:path`, `[ipv6]:path`, or local path.
pub fn parse_path_spec(raw: &str) -> Result<PathSpec> {
    if raw == "-" {
        return Ok(PathSpec::Stdin);
    }
    // Bracketed IPv6: [fe80::1]:/path
    if let Some(rest) = raw.strip_prefix('[')
        && let Some(end) = rest.find("]:")
    {
        let host = rest[..end].to_string();
        let path = rest[end + 2..].to_string();
        if host.is_empty() || path.is_empty() {
            bail!("invalid remote spec: {raw:?}");
        }
        return Ok(PathSpec::Remote { host, path });
    }
    // Classic scp rule: a ':' before any '/' indicates remote host:path.
    if let Some(colon) = raw.find(':') {
        let before = &raw[..colon];
        let after = &raw[colon + 1..];
        if !before.is_empty() && !before.contains('/') {
            let path = if after.is_empty() { "." } else { after };
            return Ok(PathSpec::Remote {
                host: before.to_string(),
                path: path.to_string(),
            });
        }
    }
    Ok(PathSpec::Local(raw.to_string()))
}

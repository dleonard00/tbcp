use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Result, bail};
use indicatif::{ProgressBar, ProgressStyle};
use serde::Serialize;

use crate::transfer::{ProgressSink, TransferStats};

pub struct BarProgress {
    bar: ProgressBar,
    retransmits: AtomicU64,
}

impl BarProgress {
    pub fn new(total_bytes: u64, label: String, quiet: bool) -> Self {
        let bar = if quiet {
            ProgressBar::hidden()
        } else if total_bytes > 0 {
            let pb = ProgressBar::new(total_bytes);
            pb.set_style(
                ProgressStyle::with_template(
                    "{prefix:.cyan.bold} [{bar:32.green/dim}] {bytes}/{total_bytes} ({decimal_bytes_per_sec}, ETA {eta}) {msg}",
                )
                .unwrap()
                .progress_chars("=> "),
            );
            pb.set_prefix(label.clone());
            pb.enable_steady_tick(Duration::from_millis(80));
            pb
        } else {
            let pb = ProgressBar::new_spinner();
            pb.set_style(
                ProgressStyle::with_template(
                    "{spinner:.green} {prefix:.cyan.bold} {bytes} ({decimal_bytes_per_sec}) {msg}",
                )
                .unwrap(),
            );
            pb.set_prefix(label.clone());
            pb.enable_steady_tick(Duration::from_millis(80));
            pb
        };
        Self {
            bar,
            retransmits: AtomicU64::new(0),
        }
    }

    pub fn finish(&self) {
        self.bar.finish_and_clear();
    }
}

impl ProgressSink for BarProgress {
    fn add_bytes(&self, n: u64) {
        self.bar.inc(n);
    }

    fn add_retransmit(&self, n: u64) {
        let total = self.retransmits.fetch_add(n, Ordering::Relaxed) + n;
        self.bar.set_message(format!("retx:{total}"));
    }
}

#[derive(Serialize)]
pub struct TransferSummaryJson {
    pub transport: String,
    pub rails: Vec<String>,
    pub bytes: u64,
    pub chunks: u64,
    pub skipped_files: u64,
    pub skipped_bytes: u64,
    pub retransmits: u64,
    pub elapsed_secs: f64,
    pub gb_per_sec: f64,
    pub per_rail_bytes: Vec<(String, u64)>,
}

pub fn print_transfer_summary(
    stats: &TransferStats,
    transport_name: &str,
    rail_labels: &[String],
    skipped_files: u64,
    skipped_bytes: u64,
    json: bool,
    quiet: bool,
) {
    if json {
        let summary = TransferSummaryJson {
            transport: transport_name.to_string(),
            rails: rail_labels.to_vec(),
            bytes: stats.total_bytes,
            chunks: stats.total_chunks,
            skipped_files,
            skipped_bytes,
            retransmits: stats.retransmits,
            elapsed_secs: stats.elapsed.as_secs_f64(),
            gb_per_sec: stats.gb_per_sec(),
            per_rail_bytes: stats.per_rail_bytes.clone(),
        };
        println!("{}", serde_json::to_string_pretty(&summary).unwrap());
        return;
    }
    if quiet {
        return;
    }

    let elapsed_s = stats.elapsed.as_secs_f64();
    let gbps = stats.gb_per_sec();
    let link_str = if rail_labels.is_empty() {
        transport_name.to_string()
    } else {
        format!("{transport_name} ({})", rail_labels.join(", "))
    };
    let mut extra = String::new();
    if skipped_files > 0 {
        extra.push_str(&format!(
            ", skipped {} files ({})",
            skipped_files,
            format_bytes(skipped_bytes)
        ));
    }
    if stats.retransmits > 0 {
        extra.push_str(&format!(", retransmits: {}", stats.retransmits));
    }
    eprintln!(
        "Copied {} in {:.2}s ({:.2} GB/s) via {}{}",
        format_bytes(stats.total_bytes),
        elapsed_s,
        gbps,
        link_str,
        extra
    );
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1_000.0;
    const MB: f64 = 1_000_000.0;
    const GB: f64 = 1_000_000_000.0;
    const TB: f64 = 1_000_000_000_000.0;
    let b = bytes as f64;
    if b >= TB {
        format!("{:.2} TB", b / TB)
    } else if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

/// Parses human-friendly sizes like `4M`, `4MiB`, `2G`, `512K`, `1048576`.
pub fn parse_size(s: &str) -> Result<u64> {
    let raw = s.trim();
    if raw.is_empty() {
        bail!("empty size value");
    }
    let idx = raw
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(raw.len());
    let num_str = &raw[..idx];
    let unit = raw[idx..].trim().to_ascii_lowercase();
    let val: f64 = num_str
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid size: {s:?}"))?;
    if !val.is_finite() || val < 0.0 {
        bail!("invalid negative size: {s:?}");
    }
    let mult: f64 = match unit.as_str() {
        "" | "b" => 1.0,
        "k" | "kb" | "kib" => 1024.0,
        "m" | "mb" | "mib" => 1024.0 * 1024.0,
        "g" | "gb" | "gib" => 1024.0 * 1024.0 * 1024.0,
        "t" | "tb" | "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => bail!("unknown size suffix in {s:?} (use K, M, G, T)"),
    };
    Ok((val * mult).round() as u64)
}

use std::collections::HashSet;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::control::ControlChannel;
use crate::protocol::{CtrlMsg, PROTOCOL_VERSION};
use crate::rdma::{GidEntry, GidKind, RdmaDeviceInfo, RdmaRail, RdmaWc, RdmaWorkReq, list_devices, rdma_available};

const PROBE_REPLY_MASK: u64 = 0xA5A5_5A5A_5A5A_A5A5;
const PROBE_MSG_LEN: u32 = 64;
const PROBE_WR_SEND: u64 = 1;
const PROBE_WR_RECV: u64 = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiscoveredRail {
    pub local_dev: String,
    pub local_sgid: u16,
    pub remote_dev: String,
    pub remote_sgid: u16,
    pub rtt_us: u64,
    pub speed_gbps: f64,
    pub local_addr: String,
    pub remote_addr: String,
    pub max_mr_size: u64,
    pub max_msg_sz: u32,
}

#[derive(Clone, Debug)]
struct Candidate {
    priority: u8,
    local_dev: String,
    local_gid: GidEntry,
    remote_dev: String,
    remote_gid: GidEntry,
    speed_gbps: f64,
    max_mr_size: u64,
    max_msg_sz: u32,
}

pub fn local_hostname() -> String {
    let mut buf = [0u8; 256];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        let s = String::from_utf8_lossy(&buf[..len]).to_string();
        if !s.is_empty() {
            return s;
        }
    }
    "unknown".to_string()
}

pub fn local_os_version() -> String {
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = Command::new("sw_vers").arg("-productVersion").output()
            && out.status.success()
        {
            let ver = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !ver.is_empty() {
                return format!("macOS {ver}");
            }
        }
    }
    std::env::consts::OS.to_string()
}

/// Checks whether macOS's "Thunderbolt Bridge" network service is currently enabled.
pub fn check_tb_bridge_active() -> Option<bool> {
    #[cfg(target_os = "macos")]
    {
        let out = Command::new("networksetup")
            .arg("-listallnetworkservices")
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed == "Thunderbolt Bridge" {
                return Some(true);
            }
            if trimmed == "*Thunderbolt Bridge" {
                return Some(false);
            }
        }
        Some(false)
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

pub fn check_rdma_ctl_status() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        let out = Command::new("/usr/bin/rdma_ctl").arg("status").output().ok()?;
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !s.is_empty() {
            return Some(s);
        }
        let e = String::from_utf8_lossy(&out.stderr).trim().to_string();
        if !e.is_empty() {
            return Some(e);
        }
        None
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

pub fn build_local_hello() -> CtrlMsg {
    let (avail, rdma_err, devices) = match rdma_available() {
        Ok(()) => match list_devices() {
            Ok(devs) => (true, None, devs),
            Err(e) => (false, Some(e.to_string()), Vec::new()),
        },
        Err(e) => (false, Some(e), Vec::new()),
    };

    CtrlMsg::Hello {
        version: PROTOCOL_VERSION,
        hostname: local_hostname(),
        os_version: local_os_version(),
        rdma_available: avail,
        rdma_error: rdma_err,
        tb_bridge_active: check_tb_bridge_active(),
        devices,
    }
}

fn ipv4_to_u32(ip: std::net::Ipv4Addr) -> u32 {
    u32::from_be_bytes(ip.octets())
}

fn build_candidates(
    local_devs: &[RdmaDeviceInfo],
    remote_devs: &[RdmaDeviceInfo],
    dev_filter: Option<&[String]>,
    gid_override: Option<u16>,
) -> Vec<Candidate> {
    let mut out = Vec::new();

    for l in local_devs.iter().filter(|d| d.is_active && !d.gids.is_empty()) {
        if let Some(filter) = dev_filter
            && !filter.iter().any(|f| f == &l.name)
        {
            continue;
        }
        for r in remote_devs.iter().filter(|d| d.is_active && !d.gids.is_empty()) {
            let speed = l.speed_gbps().min(r.speed_gbps());
            let max_mr_size = l.max_mr_size.min(r.max_mr_size);
            let max_msg_sz = l.max_msg_sz.min(r.max_msg_sz);

            if let Some(gidx) = gid_override {
                if let (Some(lg), Some(rg)) = (l.gid_by_index(gidx), r.gid_by_index(gidx)) {
                    out.push(Candidate {
                        priority: 0,
                        local_dev: l.name.clone(),
                        local_gid: lg.clone(),
                        remote_dev: r.name.clone(),
                        remote_gid: rg.clone(),
                        speed_gbps: speed,
                        max_mr_size,
                        max_msg_sz,
                    });
                }
                continue;
            }

            let l_v4 = l.ipv4_gid().and_then(|g| g.ipv4().map(|ip| (g, ipv4_to_u32(ip))));
            let r_v4 = r.ipv4_gid().and_then(|g| g.ipv4().map(|ip| (g, ipv4_to_u32(ip))));

            let mut mismatched_slash30 = false;
            if let (Some((lg, lip)), Some((rg, rip))) = (l_v4, r_v4) {
                if lip != rip && (lip & !3u32) == (rip & !3u32) {
                    out.push(Candidate {
                        priority: 0,
                        local_dev: l.name.clone(),
                        local_gid: lg.clone(),
                        remote_dev: r.name.clone(),
                        remote_gid: rg.clone(),
                        speed_gbps: speed,
                        max_mr_size,
                        max_msg_sz,
                    });
                } else if lip != rip && (lip & !0xffu32) == (rip & !0xffu32) {
                    mismatched_slash30 = true;
                    out.push(Candidate {
                        priority: 1,
                        local_dev: l.name.clone(),
                        local_gid: lg.clone(),
                        remote_dev: r.name.clone(),
                        remote_gid: rg.clone(),
                        speed_gbps: speed,
                        max_mr_size,
                        max_msg_sz,
                    });
                } else {
                    mismatched_slash30 = true;
                }
            }

            let both_unconfigured_v4 = l_v4.is_none() && r_v4.is_none();
            if let (Some(lg), Some(rg)) = (l.link_local_gid(), r.link_local_gid()) {
                out.push(Candidate {
                    priority: if mismatched_slash30 {
                        5
                    } else if both_unconfigured_v4 {
                        2
                    } else {
                        3
                    },
                    local_dev: l.name.clone(),
                    local_gid: lg.clone(),
                    remote_dev: r.name.clone(),
                    remote_gid: rg.clone(),
                    speed_gbps: speed,
                    max_mr_size,
                    max_msg_sz,
                });
            }

            if let (Some(lg), Some(rg)) = (l.native_gid(), r.native_gid())
                && lg.kind == GidKind::Native
                && rg.kind == GidKind::Native
            {
                out.push(Candidate {
                    priority: if mismatched_slash30 { 6 } else { 4 },
                    local_dev: l.name.clone(),
                    local_gid: lg.clone(),
                    remote_dev: r.name.clone(),
                    remote_gid: rg.clone(),
                    speed_gbps: speed,
                    max_mr_size,
                    max_msg_sz,
                });
            }
        }
    }

    out.sort_by(|a, b| {
        a.priority
            .cmp(&b.priority)
            .then_with(|| a.local_dev.cmp(&b.local_dev))
            .then_with(|| a.remote_dev.cmp(&b.remote_dev))
    });
    out
}

fn next_psn(seq: u32) -> u32 {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    (t ^ (seq.wrapping_mul(0x9e37_79b9)) ^ 0x13579) & 0x00ff_ffff
}

/// Discovers and bidirectionally verifies all direct RDMA links between local and remote.
#[allow(clippy::too_many_arguments)]
pub fn discover_rdma_rails(
    ch: &mut ControlChannel,
    local_devs: &[RdmaDeviceInfo],
    remote_devs: &[RdmaDeviceInfo],
    dev_filter: Option<&[String]>,
    gid_override: Option<u16>,
    max_rails: Option<usize>,
    probe_timeout_ms: u64,
    verbose: bool,
) -> Result<Vec<DiscoveredRail>> {
    let candidates = build_candidates(local_devs, remote_devs, dev_filter, gid_override);
    let mut matched = Vec::new();
    let mut used_local: HashSet<String> = HashSet::new();
    let mut used_remote: HashSet<String> = HashSet::new();
    let mut seen_p0_match = false;
    let limit = max_rails.unwrap_or(usize::MAX);

    for (idx, cand) in candidates.iter().enumerate() {
        if matched.len() >= limit {
            break;
        }
        if used_local.contains(&cand.local_dev) || used_remote.contains(&cand.remote_dev) {
            continue;
        }
        // If we already verified exact /30 IPv4 matches, don't waste time probing
        // ports that belong to explicitly different /30 subnets.
        if seen_p0_match && cand.priority >= 5 {
            continue;
        }

        if verbose {
            eprintln!(
                "[discover] probing {}:gid[{}] ({}) <-> {}:gid[{}] ({}) [p={}]",
                cand.local_dev,
                cand.local_gid.index,
                cand.local_gid.display_addr(),
                cand.remote_dev,
                cand.remote_gid.index,
                cand.remote_gid.display_addr(),
                cand.priority
            );
        }

        let psn = next_psn(idx as u32 + 1);
        let token: u64 = 0x5442_4350_0000_0000u64 ^ ((idx as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));

        match probe_pair_initiator(ch, cand, psn, token, probe_timeout_ms) {
            Ok(Some(rtt_us)) => {
                if verbose {
                    eprintln!(
                        "[discover] VERIFIED {} <-> {} (rtt={} us)",
                        cand.local_dev, cand.remote_dev, rtt_us
                    );
                }
                if cand.priority == 0 {
                    seen_p0_match = true;
                }
                used_local.insert(cand.local_dev.clone());
                used_remote.insert(cand.remote_dev.clone());
                matched.push(DiscoveredRail {
                    local_dev: cand.local_dev.clone(),
                    local_sgid: cand.local_gid.index,
                    remote_dev: cand.remote_dev.clone(),
                    remote_sgid: cand.remote_gid.index,
                    rtt_us,
                    speed_gbps: cand.speed_gbps,
                    local_addr: cand.local_gid.display_addr(),
                    remote_addr: cand.remote_gid.display_addr(),
                    max_mr_size: cand.max_mr_size,
                    max_msg_sz: cand.max_msg_sz,
                });
            }
            Ok(None) => {
                if verbose {
                    eprintln!(
                        "[discover] no link: {} <-> {}",
                        cand.local_dev, cand.remote_dev
                    );
                }
            }
            Err(e) => {
                if verbose {
                    eprintln!(
                        "[discover] probe error {} <-> {}: {e}",
                        cand.local_dev, cand.remote_dev
                    );
                }
            }
        }
    }

    Ok(matched)
}

fn probe_pair_initiator(
    ch: &mut ControlChannel,
    cand: &Candidate,
    psn: u32,
    token: u64,
    timeout_ms: u64,
) -> Result<Option<u64>> {
    let rail = match RdmaRail::open(
        &cand.local_dev,
        cand.local_gid.index,
        2,
        4096,
        4,
        4,
        psn,
    ) {
        Ok(r) => r,
        Err(_) => return Ok(None),
    };

    // Pre-post recv on slot 1 before peer transitions to RTS.
    rail.post_recv_batch(&[RdmaWorkReq {
        slot_idx: 1,
        length: PROBE_MSG_LEN,
        wr_id: PROBE_WR_RECV,
    }])?;

    ch.send_ctrl(&CtrlMsg::ProbeOpen {
        dev_name: cand.remote_dev.clone(),
        sgid_index: cand.remote_gid.index,
        peer_endpoint: rail.local,
        token,
    })?;

    let remote_ep = match ch.recv_ctrl()? {
        CtrlMsg::ProbeReady { endpoint } => endpoint,
        CtrlMsg::ProbeFail { .. } => return Ok(None),
        other => bail!("unexpected message during ProbeOpen: {other:?}"),
    };

    if rail.connect(&remote_ep).is_err() {
        ch.send_ctrl(&CtrlMsg::ProbeResult {
            ok: false,
            rtt_us: None,
            reason: Some("initiator connect failed".to_string()),
        })?;
        let _ = ch.recv_ctrl()?;
        return Ok(None);
    }

    // Signal remote that initiator is RTS and has recv posted.
    ch.send_ctrl(&CtrlMsg::ProbeGo)?;

    // Write token into slot 0 and transmit.
    unsafe {
        let sbuf = rail.slot_mut(0);
        sbuf[..8].copy_from_slice(&token.to_le_bytes());
    }
    let t0 = Instant::now();
    rail.post_send_batch(&[RdmaWorkReq {
        slot_idx: 0,
        length: PROBE_MSG_LEN,
        wr_id: PROBE_WR_SEND,
    }])?;

    let expected_reply = token ^ PROBE_REPLY_MASK;
    let (local_ok, rtt_us) = poll_probe(&rail, expected_reply, t0, timeout_ms);
    drop(rail);

    ch.send_ctrl(&CtrlMsg::ProbeResult {
        ok: local_ok,
        rtt_us,
        reason: None,
    })?;

    let remote_ok = match ch.recv_ctrl()? {
        CtrlMsg::ProbeResult { ok, .. } => ok,
        other => bail!("unexpected message during ProbeResult: {other:?}"),
    };

    if local_ok && remote_ok {
        Ok(Some(rtt_us.unwrap_or(0)))
    } else {
        Ok(None)
    }
}

/// Server-side handler for a single `CtrlMsg::ProbeOpen` message.
pub fn handle_probe_open(
    ch: &mut ControlChannel,
    dev_name: &str,
    sgid_index: u16,
    peer_endpoint: crate::rdma::RdmaEndpoint,
    token: u64,
    timeout_ms: u64,
) -> Result<()> {
    let psn = next_psn(peer_endpoint.qpn ^ 0x55aa);
    let rail = match RdmaRail::open(dev_name, sgid_index, 2, 4096, 4, 4, psn) {
        Ok(r) => r,
        Err(e) => {
            ch.send_ctrl(&CtrlMsg::ProbeFail {
                reason: e.to_string(),
            })?;
            return Ok(());
        }
    };

    if let Err(e) = rail.post_recv_batch(&[RdmaWorkReq {
        slot_idx: 1,
        length: PROBE_MSG_LEN,
        wr_id: PROBE_WR_RECV,
    }]) {
        ch.send_ctrl(&CtrlMsg::ProbeFail {
            reason: e.to_string(),
        })?;
        return Ok(());
    }

    if let Err(e) = rail.connect(&peer_endpoint) {
        ch.send_ctrl(&CtrlMsg::ProbeFail {
            reason: e.to_string(),
        })?;
        return Ok(());
    }

    ch.send_ctrl(&CtrlMsg::ProbeReady {
        endpoint: rail.local,
    })?;

    match ch.recv_ctrl()? {
        CtrlMsg::ProbeGo => {}
        CtrlMsg::ProbeResult { .. } => {
            drop(rail);
            ch.send_ctrl(&CtrlMsg::ProbeResult {
                ok: false,
                rtt_us: None,
                reason: None,
            })?;
            return Ok(());
        }
        other => bail!("unexpected message waiting for ProbeGo: {other:?}"),
    }

    let reply_token = token ^ PROBE_REPLY_MASK;
    unsafe {
        let sbuf = rail.slot_mut(0);
        sbuf[..8].copy_from_slice(&reply_token.to_le_bytes());
    }
    let t0 = Instant::now();
    let _ = rail.post_send_batch(&[RdmaWorkReq {
        slot_idx: 0,
        length: PROBE_MSG_LEN,
        wr_id: PROBE_WR_SEND,
    }]);

    let (local_ok, rtt_us) = poll_probe(&rail, token, t0, timeout_ms);
    drop(rail);

    let _initiator_res = ch.recv_ctrl()?;
    ch.send_ctrl(&CtrlMsg::ProbeResult {
        ok: local_ok,
        rtt_us,
        reason: None,
    })?;
    Ok(())
}

fn poll_probe(rail: &RdmaRail, expected_token: u64, t0: Instant, timeout_ms: u64) -> (bool, Option<u64>) {
    let deadline = Duration::from_millis(timeout_ms);
    let mut got_send = false;
    let mut got_recv = false;
    let mut rtt_us = None;
    let mut wcs = [RdmaWc::default(); 8];

    while t0.elapsed() < deadline {
        match rail.poll_cq(&mut wcs) {
            Ok(0) => {
                std::hint::spin_loop();
                if t0.elapsed() > Duration::from_millis(2) {
                    std::thread::sleep(Duration::from_micros(50));
                }
            }
            Ok(n) => {
                for wc in &wcs[..n] {
                    if wc.status != 0 {
                        return (false, None);
                    }
                    if wc.wr_id == PROBE_WR_SEND {
                        got_send = true;
                    } else if wc.wr_id == PROBE_WR_RECV {
                        got_recv = true;
                        rtt_us = Some(t0.elapsed().as_micros() as u64);
                    }
                }
                if got_send && got_recv {
                    let received = unsafe {
                        let rbuf = rail.slot_ref(1);
                        u64::from_le_bytes(rbuf[..8].try_into().unwrap())
                    };
                    return (received == expected_token, rtt_us);
                }
            }
            Err(_) => return (false, None),
        }
    }
    (false, None)
}

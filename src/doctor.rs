use anyhow::Result;
use serde::Serialize;

use crate::cli::{DevicesArgs, DoctorArgs};
use crate::discover::{
    DiscoveredRail, build_local_hello, check_rdma_ctl_status, discover_rdma_rails,
};
use crate::protocol::CtrlMsg;
use crate::rdma::{RdmaDeviceInfo, list_devices, rdma_available};
use crate::session::{PeerHello, connect_initiator, exchange_hello_initiator};
use crate::ui::format_bytes;

#[derive(Serialize)]
struct HostDiag {
    hostname: String,
    os_version: String,
    rdma_ctl: Option<String>,
    rdma_available: bool,
    rdma_error: Option<String>,
    tb_bridge_active: Option<bool>,
    devices: Vec<RdmaDeviceInfo>,
}

#[derive(Serialize)]
struct DoctorReport {
    local: HostDiag,
    remote: Option<HostDiag>,
    verified_links: Vec<DiscoveredRail>,
}

pub fn run_devices(args: &DevicesArgs) -> Result<()> {
    if let Err(e) = rdma_available() {
        anyhow::bail!("RDMA unavailable: {e}");
    }
    let devs = list_devices()?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&devs)?);
        return Ok(());
    }
    if devs.is_empty() {
        println!("No RDMA devices found. Enable RDMA in Recovery Mode with `rdma_ctl enable`.");
        return Ok(());
    }
    print_device_table(&devs);
    Ok(())
}

pub fn run_doctor(args: &DoctorArgs) -> Result<()> {
    let rdma_ctl = check_rdma_ctl_status();

    let (local_diag, remote_diag, links) = if args.host.is_some() || args.conn.connect.is_some() {
        let mut ch = connect_initiator(args.host.as_deref(), &args.conn, args.verbose)?;
        let (local_h, remote_h) = exchange_hello_initiator(&mut ch)?;
        let links = if local_h.rdma_available && remote_h.rdma_available {
            discover_rdma_rails(
                &mut ch,
                &local_h.devices,
                &remote_h.devices,
                args.conn.dev.as_deref(),
                args.conn.gid_index,
                args.conn.max_rails,
                args.conn.probe_timeout_ms,
                args.verbose,
            )?
        } else {
            Vec::new()
        };
        let _ = ch.send_ctrl(&CtrlMsg::DoctorDone);
        (
            hello_to_diag(local_h, rdma_ctl),
            Some(hello_to_diag(remote_h, None)),
            links,
        )
    } else {
        let local_h = match build_local_hello() {
            CtrlMsg::Hello {
                hostname,
                os_version,
                rdma_available,
                rdma_error,
                tb_bridge_active,
                devices,
                ..
            } => PeerHello {
                hostname,
                os_version,
                rdma_available,
                rdma_error,
                tb_bridge_active,
                devices,
            },
            _ => unreachable!(),
        };
        (hello_to_diag(local_h, rdma_ctl), None, Vec::new())
    };

    let report = DoctorReport {
        local: local_diag,
        remote: remote_diag,
        verified_links: links,
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    println!("=== Local Host: {} ({}) ===", report.local.hostname, report.local.os_version);
    print_host_diag(&report.local);

    if let Some(ref rem) = report.remote {
        println!("\n=== Remote Host: {} ({}) ===", rem.hostname, rem.os_version);
        print_host_diag(rem);

        println!("\n=== Verified Direct RDMA Links ===");
        if report.verified_links.is_empty() {
            println!("  NONE — no bidirectional RDMA path verified between these two Macs.");
            println!("  Check: direct TB5 cable plugged in, `rdma_ctl enable` on both Macs,");
            println!("  and `Thunderbolt Bridge` disabled in System Settings > Network.");
        } else {
            let total_gbps: f64 = report.verified_links.iter().map(|l| l.speed_gbps).sum();
            for l in &report.verified_links {
                println!(
                    "  [OK] {}:gid[{}] ({})  <-->  {}:gid[{}] ({})  |  {:.0} Gbps  |  RTT {} us",
                    l.local_dev,
                    l.local_sgid,
                    l.local_addr,
                    l.remote_dev,
                    l.remote_sgid,
                    l.remote_addr,
                    l.speed_gbps,
                    l.rtt_us
                );
            }
            println!(
                "\n  Ready: {} direct RDMA rail(s), {:.0} Gbps aggregate physical bandwidth.",
                report.verified_links.len(),
                total_gbps
            );
        }
    }

    Ok(())
}

fn hello_to_diag(h: PeerHello, rdma_ctl: Option<String>) -> HostDiag {
    HostDiag {
        hostname: h.hostname,
        os_version: h.os_version,
        rdma_ctl,
        rdma_available: h.rdma_available,
        rdma_error: h.rdma_error,
        tb_bridge_active: h.tb_bridge_active,
        devices: h.devices,
    }
}

fn print_host_diag(d: &HostDiag) {
    if let Some(ref ctl) = d.rdma_ctl {
        println!("  rdma_ctl:           {ctl}");
    }
    println!(
        "  librdma.dylib:      {}",
        if d.rdma_available {
            "OK"
        } else {
            d.rdma_error.as_deref().unwrap_or("unavailable")
        }
    );
    match d.tb_bridge_active {
        Some(false) => println!("  Thunderbolt Bridge: disabled (OK)"),
        Some(true) => println!(
            "  Thunderbolt Bridge: ACTIVE [WARNING: breaks RDMA — disable in System Settings > Network]"
        ),
        None => println!("  Thunderbolt Bridge: unknown"),
    }
    if d.devices.is_empty() {
        println!("  RDMA devices:       none");
    } else {
        println!();
        print_device_table(&d.devices);
    }
}

fn print_device_table(devs: &[RdmaDeviceInfo]) {
    println!(
        "  {:<10} {:<7} {:<8} {:<6} {:<7} {:<10} GIDS",
        "DEVICE", "STATE", "SPEED", "MTU", "MAX_QP", "MAX_MR"
    );
    for dev in devs {
        let gids: Vec<String> = dev
            .gids
            .iter()
            .map(|g| format!("[{}]:{}", g.index, g.display_addr()))
            .collect();
        let speed = if dev.is_active && dev.active_speed_mbps > 0 {
            format!("{:.0} Gbps", dev.speed_gbps())
        } else {
            "-".to_string()
        };
        println!(
            "  {:<10} {:<7} {:<8} {:<6} {:<7} {:<10} {}",
            dev.name,
            dev.port_state_str(),
            speed,
            dev.active_mtu_bytes,
            dev.max_qp,
            format_bytes(dev.max_mr_size),
            gids.join(", ")
        );
    }
}

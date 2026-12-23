use std::ffi::{CStr, CString};
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::ptr::NonNull;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

pub const TBCP_MAX_GIDS: usize = 16;
pub const TBCP_DEV_NAME_LEN: usize = 64;
pub const TBCP_ERR_LEN: usize = 256;
pub const TBCP_PAGE_ALIGN: usize = 16384;

#[repr(C)]
#[derive(Clone, Copy)]
struct RawGid {
    index: u16,
    kind: u8,
    _pad: u8,
    raw: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct RawDeviceInfo {
    name: [libc::c_char; TBCP_DEV_NAME_LEN],
    node_guid: u64,
    max_mr_size: u64,
    max_msg_sz: u32,
    max_mr: u32,
    max_qp: u32,
    max_qp_wr: u32,
    max_cqe: u32,
    max_sge: u32,
    active_mtu_bytes: u32,
    active_speed_mbps: u32,
    lid: u16,
    port_state: u8,
    is_active: u8,
    num_gids: u8,
    _pad: [u8; 3],
    gids: [RawGid; TBCP_MAX_GIDS],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct RawEndpoint {
    qpn: u32,
    psn: u32,
    lid: u16,
    sgid_index: u16,
    active_mtu_enum: u32,
    gid: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct RdmaWc {
    pub wr_id: u64,
    pub status: u32,
    pub opcode: u32,
    pub byte_len: u32,
    pub _pad: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct RdmaWorkReq {
    pub slot_idx: u32,
    pub length: u32,
    pub wr_id: u64,
}

#[repr(C)]
struct TbcpRail {
    _private: [u8; 0],
}

unsafe extern "C" {
    fn tbcp_rdma_available(err_buf: *mut libc::c_char, err_len: usize) -> libc::c_int;
    fn tbcp_rdma_list_devices(
        out: *mut RawDeviceInfo,
        max_devs: libc::c_int,
        err_buf: *mut libc::c_char,
        err_len: usize,
    ) -> libc::c_int;
    fn tbcp_rail_open(
        dev_name: *const libc::c_char,
        sgid_index: u16,
        num_slots: u32,
        slot_bytes: u32,
        max_send_wr: u32,
        max_recv_wr: u32,
        psn: u32,
        out_local: *mut RawEndpoint,
        err_buf: *mut libc::c_char,
        err_len: usize,
    ) -> *mut TbcpRail;
    fn tbcp_rail_connect(
        rail: *mut TbcpRail,
        remote: *const RawEndpoint,
        err_buf: *mut libc::c_char,
        err_len: usize,
    ) -> libc::c_int;
    fn tbcp_rail_slot_ptr(rail: *mut TbcpRail, slot_idx: u32) -> *mut u8;
    fn tbcp_rail_slot_stride(rail: *const TbcpRail) -> u32;
    fn tbcp_rail_num_slots(rail: *const TbcpRail) -> u32;
    fn tbcp_rail_num_mrs(rail: *const TbcpRail) -> u32;
    fn tbcp_rail_max_mr_size(rail: *const TbcpRail) -> u64;
    fn tbcp_rail_max_msg_sz(rail: *const TbcpRail) -> u32;
    fn tbcp_rail_post_send_batch(
        rail: *mut TbcpRail,
        reqs: *const RdmaWorkReq,
        count: u32,
    ) -> libc::c_int;
    fn tbcp_rail_post_recv_batch(
        rail: *mut TbcpRail,
        reqs: *const RdmaWorkReq,
        count: u32,
    ) -> libc::c_int;
    fn tbcp_rail_poll_cq(rail: *mut TbcpRail, out: *mut RdmaWc, max_wc: libc::c_int) -> libc::c_int;
    fn tbcp_wc_status_str(status: u32) -> *const libc::c_char;
    fn tbcp_rail_close(rail: *mut TbcpRail);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GidKind {
    Native,
    LinkLocalV6,
    Ipv4Mapped,
    OtherV6,
}

impl From<u8> for GidKind {
    fn from(v: u8) -> Self {
        match v {
            1 => GidKind::LinkLocalV6,
            2 => GidKind::Ipv4Mapped,
            3 => GidKind::OtherV6,
            _ => GidKind::Native,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GidEntry {
    pub index: u16,
    pub kind: GidKind,
    pub raw: [u8; 16],
}

impl GidEntry {
    pub fn ipv4(&self) -> Option<Ipv4Addr> {
        if self.kind == GidKind::Ipv4Mapped {
            Some(Ipv4Addr::new(
                self.raw[12],
                self.raw[13],
                self.raw[14],
                self.raw[15],
            ))
        } else {
            None
        }
    }

    pub fn display_addr(&self) -> String {
        if let Some(ip) = self.ipv4() {
            ip.to_string()
        } else {
            Ipv6Addr::from(self.raw).to_string()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RdmaDeviceInfo {
    pub name: String,
    pub node_guid: u64,
    pub max_mr_size: u64,
    pub max_msg_sz: u32,
    pub max_mr: u32,
    pub max_qp: u32,
    pub max_qp_wr: u32,
    pub max_cqe: u32,
    pub max_sge: u32,
    pub active_mtu_bytes: u32,
    pub active_speed_mbps: u32,
    pub lid: u16,
    pub port_state: u8,
    pub is_active: bool,
    pub gids: Vec<GidEntry>,
}

impl RdmaDeviceInfo {
    pub fn ipv4_gid(&self) -> Option<&GidEntry> {
        self.gids.iter().find(|g| g.kind == GidKind::Ipv4Mapped)
    }

    pub fn link_local_gid(&self) -> Option<&GidEntry> {
        self.gids.iter().find(|g| g.kind == GidKind::LinkLocalV6)
    }

    pub fn native_gid(&self) -> Option<&GidEntry> {
        self.gids
            .iter()
            .find(|g| g.kind == GidKind::Native)
            .or_else(|| self.gids.first())
    }

    pub fn gid_by_index(&self, idx: u16) -> Option<&GidEntry> {
        self.gids.iter().find(|g| g.index == idx)
    }

    pub fn port_state_str(&self) -> &'static str {
        match self.port_state {
            1 => "DOWN",
            2 => "INIT",
            3 => "ARMED",
            4 => "ACTIVE",
            5 => "ACTIVE_DEFER",
            _ => "UNKNOWN",
        }
    }

    pub fn speed_gbps(&self) -> f64 {
        self.active_speed_mbps as f64 / 1000.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RdmaEndpoint {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub sgid_index: u16,
    pub active_mtu_enum: u32,
    pub gid: [u8; 16],
}

impl From<RawEndpoint> for RdmaEndpoint {
    fn from(r: RawEndpoint) -> Self {
        Self {
            qpn: r.qpn,
            psn: r.psn,
            lid: r.lid,
            sgid_index: r.sgid_index,
            active_mtu_enum: r.active_mtu_enum,
            gid: r.gid,
        }
    }
}

impl From<&RdmaEndpoint> for RawEndpoint {
    fn from(e: &RdmaEndpoint) -> Self {
        Self {
            qpn: e.qpn,
            psn: e.psn,
            lid: e.lid,
            sgid_index: e.sgid_index,
            active_mtu_enum: e.active_mtu_enum,
            gid: e.gid,
        }
    }
}

fn c_err_to_string(buf: &[libc::c_char]) -> String {
    let s = unsafe { CStr::from_ptr(buf.as_ptr()) };
    s.to_string_lossy().into_owned()
}

pub fn rdma_available() -> Result<(), String> {
    let mut err = [0 as libc::c_char; TBCP_ERR_LEN];
    let ok = unsafe { tbcp_rdma_available(err.as_mut_ptr(), err.len()) };
    if ok == 1 {
        Ok(())
    } else {
        Err(c_err_to_string(&err))
    }
}

pub fn list_devices() -> Result<Vec<RdmaDeviceInfo>> {
    const MAX_DEVS: usize = 32;
    let mut raw = vec![
        RawDeviceInfo {
            name: [0; TBCP_DEV_NAME_LEN],
            node_guid: 0,
            max_mr_size: 0,
            max_msg_sz: 0,
            max_mr: 0,
            max_qp: 0,
            max_qp_wr: 0,
            max_cqe: 0,
            max_sge: 0,
            active_mtu_bytes: 0,
            active_speed_mbps: 0,
            lid: 0,
            port_state: 0,
            is_active: 0,
            num_gids: 0,
            _pad: [0; 3],
            gids: [RawGid {
                index: 0,
                kind: 0,
                _pad: 0,
                raw: [0; 16],
            }; TBCP_MAX_GIDS],
        };
        MAX_DEVS
    ];
    let mut err = [0 as libc::c_char; TBCP_ERR_LEN];
    let n = unsafe {
        tbcp_rdma_list_devices(
            raw.as_mut_ptr(),
            MAX_DEVS as libc::c_int,
            err.as_mut_ptr(),
            err.len(),
        )
    };
    if n < 0 {
        bail!("{}", c_err_to_string(&err));
    }

    let mut out = Vec::with_capacity(n as usize);
    for r in raw.iter().take(n as usize) {
        let name = unsafe { CStr::from_ptr(r.name.as_ptr()) }
            .to_string_lossy()
            .into_owned();
        let mut gids = Vec::with_capacity(r.num_gids as usize);
        for g in r.gids.iter().take(r.num_gids as usize) {
            gids.push(GidEntry {
                index: g.index,
                kind: GidKind::from(g.kind),
                raw: g.raw,
            });
        }
        out.push(RdmaDeviceInfo {
            name,
            node_guid: r.node_guid,
            max_mr_size: r.max_mr_size,
            max_msg_sz: r.max_msg_sz,
            max_mr: r.max_mr,
            max_qp: r.max_qp,
            max_qp_wr: r.max_qp_wr,
            max_cqe: r.max_cqe,
            max_sge: r.max_sge,
            active_mtu_bytes: r.active_mtu_bytes,
            active_speed_mbps: r.active_speed_mbps,
            lid: r.lid,
            port_state: r.port_state,
            is_active: r.is_active != 0,
            gids,
        });
    }
    Ok(out)
}

pub fn wc_status_str(status: u32) -> &'static str {
    let ptr = unsafe { tbcp_wc_status_str(status) };
    if ptr.is_null() {
        return "unknown";
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .unwrap_or("unknown")
}

pub struct RdmaRail {
    raw: NonNull<TbcpRail>,
    pub dev_name: String,
    pub local: RdmaEndpoint,
    pub num_slots: u32,
    pub slot_stride: u32,
    pub num_mrs: u32,
    #[allow(dead_code)]
    pub max_mr_size: u64,
    #[allow(dead_code)]
    pub max_msg_sz: u32,
}

// Safety: TbcpRail's QP/CQ methods are invoked from a single dedicated RDMA thread,
// while distinct registered slot buffers are handed out exclusively by slot index
// via channels and joined before Drop runs.
unsafe impl Send for RdmaRail {}
unsafe impl Sync for RdmaRail {}

impl fmt::Debug for RdmaRail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RdmaRail")
            .field("dev_name", &self.dev_name)
            .field("qpn", &self.local.qpn)
            .field("sgid_index", &self.local.sgid_index)
            .field("num_slots", &self.num_slots)
            .field("slot_stride", &self.slot_stride)
            .field("num_mrs", &self.num_mrs)
            .finish()
    }
}

impl RdmaRail {
    pub fn open(
        dev_name: &str,
        sgid_index: u16,
        num_slots: u32,
        slot_bytes: u32,
        max_send_wr: u32,
        max_recv_wr: u32,
        psn: u32,
    ) -> Result<Self> {
        let cname = CString::new(dev_name)?;
        let mut local = RawEndpoint::default();
        let mut err = [0 as libc::c_char; TBCP_ERR_LEN];
        let ptr = unsafe {
            tbcp_rail_open(
                cname.as_ptr(),
                sgid_index,
                num_slots,
                slot_bytes,
                max_send_wr,
                max_recv_wr,
                psn,
                &mut local,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        let Some(raw) = NonNull::new(ptr) else {
            bail!("{}", c_err_to_string(&err));
        };
        let slot_stride = unsafe { tbcp_rail_slot_stride(raw.as_ptr()) };
        let actual_slots = unsafe { tbcp_rail_num_slots(raw.as_ptr()) };
        let num_mrs = unsafe { tbcp_rail_num_mrs(raw.as_ptr()) };
        let max_mr_size = unsafe { tbcp_rail_max_mr_size(raw.as_ptr()) };
        let max_msg_sz = unsafe { tbcp_rail_max_msg_sz(raw.as_ptr()) };

        Ok(Self {
            raw,
            dev_name: dev_name.to_string(),
            local: RdmaEndpoint::from(local),
            num_slots: actual_slots,
            slot_stride,
            num_mrs,
            max_mr_size,
            max_msg_sz,
        })
    }

    pub fn connect(&self, remote: &RdmaEndpoint) -> Result<()> {
        let raw_remote = RawEndpoint::from(remote);
        let mut err = [0 as libc::c_char; TBCP_ERR_LEN];
        let rc = unsafe {
            tbcp_rail_connect(
                self.raw.as_ptr(),
                &raw_remote,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        if rc != 0 {
            bail!("{}", c_err_to_string(&err));
        }
        Ok(())
    }

    /// # Safety
    /// Caller must guarantee exclusive access to `slot_idx` (no concurrent reader/writer
    /// or in-flight RDMA operation touching the same slot).
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn slot_mut(&self, slot_idx: u32) -> &mut [u8] {
        debug_assert!(slot_idx < self.num_slots);
        let ptr = unsafe { tbcp_rail_slot_ptr(self.raw.as_ptr(), slot_idx) };
        debug_assert!(!ptr.is_null());
        unsafe { std::slice::from_raw_parts_mut(ptr, self.slot_stride as usize) }
    }

    /// # Safety
    /// Caller must guarantee no concurrent mutable access to `slot_idx`.
    pub unsafe fn slot_ref(&self, slot_idx: u32) -> &[u8] {
        debug_assert!(slot_idx < self.num_slots);
        let ptr = unsafe { tbcp_rail_slot_ptr(self.raw.as_ptr(), slot_idx) };
        debug_assert!(!ptr.is_null());
        unsafe { std::slice::from_raw_parts(ptr, self.slot_stride as usize) }
    }

    pub fn post_send_batch(&self, reqs: &[RdmaWorkReq]) -> Result<()> {
        if reqs.is_empty() {
            return Ok(());
        }
        let rc = unsafe {
            tbcp_rail_post_send_batch(self.raw.as_ptr(), reqs.as_ptr(), reqs.len() as u32)
        };
        if rc != 0 {
            bail!(
                "ibv_post_send({}) failed: rc={} ({})",
                self.dev_name,
                rc,
                std::io::Error::from_raw_os_error(-rc)
            );
        }
        Ok(())
    }

    pub fn post_recv_batch(&self, reqs: &[RdmaWorkReq]) -> Result<()> {
        if reqs.is_empty() {
            return Ok(());
        }
        let rc = unsafe {
            tbcp_rail_post_recv_batch(self.raw.as_ptr(), reqs.as_ptr(), reqs.len() as u32)
        };
        if rc != 0 {
            bail!(
                "ibv_post_recv({}) failed: rc={} ({})",
                self.dev_name,
                rc,
                std::io::Error::from_raw_os_error(-rc)
            );
        }
        Ok(())
    }

    pub fn poll_cq(&self, out: &mut [RdmaWc]) -> Result<usize> {
        let n = unsafe {
            tbcp_rail_poll_cq(self.raw.as_ptr(), out.as_mut_ptr(), out.len() as libc::c_int)
        };
        if n < 0 {
            bail!("ibv_poll_cq({}) failed: rc={}", self.dev_name, n);
        }
        Ok(n as usize)
    }
}

impl Drop for RdmaRail {
    fn drop(&mut self) {
        unsafe {
            tbcp_rail_close(self.raw.as_ptr());
        }
    }
}

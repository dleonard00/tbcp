#ifndef TBCP_RDMA_SHIM_H
#define TBCP_RDMA_SHIM_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define TBCP_MAX_GIDS 16
#define TBCP_DEV_NAME_LEN 64
#define TBCP_ERR_LEN 256

#define TBCP_GID_KIND_NATIVE 0
#define TBCP_GID_KIND_LINK_LOCAL_V6 1
#define TBCP_GID_KIND_IPV4_MAPPED 2
#define TBCP_GID_KIND_OTHER_V6 3

#define TBCP_WC_OP_SEND 0
#define TBCP_WC_OP_RECV 1
#define TBCP_WC_OP_OTHER 2

#define TBCP_PAGE_ALIGN 16384u

typedef struct {
    uint16_t index;
    uint8_t kind;
    uint8_t _pad;
    uint8_t raw[16];
} TbcpGid;

typedef struct {
    char name[TBCP_DEV_NAME_LEN];
    uint64_t node_guid;
    uint64_t max_mr_size;
    uint32_t max_msg_sz;
    uint32_t max_mr;
    uint32_t max_qp;
    uint32_t max_qp_wr;
    uint32_t max_cqe;
    uint32_t max_sge;
    uint32_t active_mtu_bytes;
    uint32_t active_speed_mbps;
    uint16_t lid;
    uint8_t port_state;
    uint8_t is_active;
    uint8_t num_gids;
    uint8_t _pad[3];
    TbcpGid gids[TBCP_MAX_GIDS];
} TbcpDeviceInfo;

typedef struct {
    uint32_t qpn;
    uint32_t psn;
    uint16_t lid;
    uint16_t sgid_index;
    uint32_t active_mtu_enum;
    uint8_t gid[16];
} TbcpEndpoint;

typedef struct {
    uint64_t wr_id;
    uint32_t status;
    uint32_t opcode;
    uint32_t byte_len;
    uint32_t _pad;
} TbcpWc;

typedef struct {
    uint32_t slot_idx;
    uint32_t length;
    uint64_t wr_id;
} TbcpWorkReq;

typedef struct TbcpRail TbcpRail;

/* Returns 1 if librdma is available and loadable, 0 otherwise. */
int tbcp_rdma_available(char *err_buf, size_t err_len);

/* Lists up to max_devs RDMA devices. Returns count >= 0, or -1 on error. */
int tbcp_rdma_list_devices(TbcpDeviceInfo *out, int max_devs, char *err_buf, size_t err_len);

/*
 * Opens an RDMA rail on `dev_name` with a single UC QP and registers
 * `num_slots` page-aligned (16 KiB) buffers of at least `slot_bytes` bytes each,
 * packed into MRs strictly <= max_mr_size.
 */
TbcpRail *tbcp_rail_open(
    const char *dev_name,
    uint16_t sgid_index,
    uint32_t num_slots,
    uint32_t slot_bytes,
    uint32_t max_send_wr,
    uint32_t max_recv_wr,
    uint32_t psn,
    TbcpEndpoint *out_local,
    char *err_buf,
    size_t err_len
);

/* Transitions the rail's UC QP from INIT -> RTR -> RTS targeting `remote`. */
int tbcp_rail_connect(
    TbcpRail *rail,
    const TbcpEndpoint *remote,
    char *err_buf,
    size_t err_len
);

/* Returns pointer to the 16 KiB-aligned base of `slot_idx`, or NULL. */
uint8_t *tbcp_rail_slot_ptr(TbcpRail *rail, uint32_t slot_idx);

uint32_t tbcp_rail_slot_stride(const TbcpRail *rail);
uint32_t tbcp_rail_num_slots(const TbcpRail *rail);
uint32_t tbcp_rail_num_mrs(const TbcpRail *rail);
uint64_t tbcp_rail_max_mr_size(const TbcpRail *rail);
uint32_t tbcp_rail_max_msg_sz(const TbcpRail *rail);

/* Posts `count` signaled IBV_WR_SEND work requests (linked in one doorbell). */
int tbcp_rail_post_send_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count);

/* Posts `count` receive work requests (linked in one doorbell). */
int tbcp_rail_post_recv_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count);

/* Non-blocking CQ poll. Returns completions >= 0, or -1 on error. */
int tbcp_rail_poll_cq(TbcpRail *rail, TbcpWc *out, int max_wc);

/* Human-readable WC status string. */
const char *tbcp_wc_status_str(uint32_t status);

/* Strict LIFO teardown: RESET QP -> destroy QP -> CQ -> MRs -> PD -> ctx -> free. */
void tbcp_rail_close(TbcpRail *rail);

#ifdef __cplusplus
}
#endif

#endif /* TBCP_RDMA_SHIM_H */

#include "rdma_shim.h"

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void set_err(char *buf, size_t len, const char *fmt, ...) {
    if (!buf || len == 0) return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, len, fmt, ap);
    va_end(ap);
}

#if !defined(TBCP_HAS_VERBS_H) || TBCP_HAS_VERBS_H == 0

int tbcp_rdma_available(char *err_buf, size_t err_len) {
    set_err(err_buf, err_len, "tbcp was compiled without macOS infiniband/verbs.h support");
    return 0;
}

int tbcp_rdma_list_devices(TbcpDeviceInfo *out, int max_devs, char *err_buf, size_t err_len) {
    (void)out;
    (void)max_devs;
    set_err(err_buf, err_len, "RDMA not supported in this build");
    return -1;
}

TbcpRail *tbcp_rail_open(
    const char *dev_name, uint16_t sgid_index, uint32_t num_slots, uint32_t slot_bytes,
    uint32_t max_send_wr, uint32_t max_recv_wr, uint32_t psn, TbcpEndpoint *out_local,
    char *err_buf, size_t err_len
) {
    (void)dev_name; (void)sgid_index; (void)num_slots; (void)slot_bytes;
    (void)max_send_wr; (void)max_recv_wr; (void)psn; (void)out_local;
    set_err(err_buf, err_len, "RDMA not supported in this build");
    return NULL;
}

int tbcp_rail_connect(TbcpRail *rail, const TbcpEndpoint *remote, char *err_buf, size_t err_len) {
    (void)rail; (void)remote;
    set_err(err_buf, err_len, "RDMA not supported in this build");
    return -1;
}

uint8_t *tbcp_rail_slot_ptr(TbcpRail *rail, uint32_t slot_idx) { (void)rail; (void)slot_idx; return NULL; }
uint32_t tbcp_rail_slot_stride(const TbcpRail *rail) { (void)rail; return 0; }
uint32_t tbcp_rail_num_slots(const TbcpRail *rail) { (void)rail; return 0; }
uint32_t tbcp_rail_num_mrs(const TbcpRail *rail) { (void)rail; return 0; }
uint64_t tbcp_rail_max_mr_size(const TbcpRail *rail) { (void)rail; return 0; }
uint32_t tbcp_rail_max_msg_sz(const TbcpRail *rail) { (void)rail; return 0; }
int tbcp_rail_post_send_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count) {
    (void)rail; (void)reqs; (void)count; return -1;
}
int tbcp_rail_post_recv_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count) {
    (void)rail; (void)reqs; (void)count; return -1;
}
int tbcp_rail_poll_cq(TbcpRail *rail, TbcpWc *out, int max_wc) {
    (void)rail; (void)out; (void)max_wc; return -1;
}
const char *tbcp_wc_status_str(uint32_t status) { (void)status; return "unavailable"; }
void tbcp_rail_close(TbcpRail *rail) { (void)rail; }

#else /* TBCP_HAS_VERBS_H == 1 */

#include <dlfcn.h>
#include <infiniband/verbs.h>

typedef struct {
    void *handle;
    int loaded;
    char load_err[TBCP_ERR_LEN];

    struct ibv_device **(*fn_get_device_list)(int *num_devices);
    void (*fn_free_device_list)(struct ibv_device **list);
    const char *(*fn_get_device_name)(struct ibv_device *device);
    uint64_t (*fn_get_device_guid)(struct ibv_device *device);
    struct ibv_context *(*fn_open_device)(struct ibv_device *device);
    int (*fn_close_device)(struct ibv_context *context);
    int (*fn_query_device)(struct ibv_context *context, struct ibv_device_attr *device_attr);
    int (*fn_query_port)(struct ibv_context *context, uint8_t port_num,
                         struct _compat_ibv_port_attr *port_attr);
    int (*fn_query_gid)(struct ibv_context *context, uint8_t port_num, int index,
                        union ibv_gid *gid);
    struct ibv_pd *(*fn_alloc_pd)(struct ibv_context *context);
    int (*fn_dealloc_pd)(struct ibv_pd *pd);
    struct ibv_cq *(*fn_create_cq)(struct ibv_context *context, int cqe, void *cq_context,
                                   struct ibv_comp_channel *channel, int comp_vector);
    int (*fn_destroy_cq)(struct ibv_cq *cq);
    struct ibv_qp *(*fn_create_qp)(struct ibv_pd *pd, struct ibv_qp_init_attr *qp_init_attr);
    int (*fn_destroy_qp)(struct ibv_qp *qp);
    int (*fn_modify_qp)(struct ibv_qp *qp, struct ibv_qp_attr *attr, int attr_mask);
    struct ibv_mr *(*fn_reg_mr)(struct ibv_pd *pd, void *addr, size_t length, int access);
    int (*fn_dereg_mr)(struct ibv_mr *mr);
    const char *(*fn_wc_status_str)(enum ibv_wc_status status);
} IbvApi;

static IbvApi g_api;
static pthread_once_t g_api_once = PTHREAD_ONCE_INIT;

static void init_api_once(void) {
    memset(&g_api, 0, sizeof(g_api));
    g_api.handle = dlopen("/usr/lib/librdma.dylib", RTLD_NOW | RTLD_GLOBAL);
    if (!g_api.handle) {
        g_api.handle = dlopen("librdma.dylib", RTLD_NOW | RTLD_GLOBAL);
    }
    if (!g_api.handle) {
        set_err(g_api.load_err, sizeof(g_api.load_err),
                "cannot load /usr/lib/librdma.dylib (requires macOS 26.2+ on Apple Silicon): %s",
                dlerror());
        return;
    }

#define LOAD_SYM(field, name)                                                           \
    do {                                                                                \
        *(void **)(&g_api.field) = dlsym(g_api.handle, name);                           \
        if (!g_api.field) {                                                             \
            set_err(g_api.load_err, sizeof(g_api.load_err),                             \
                    "missing symbol %s in librdma.dylib: %s", name, dlerror());         \
            return;                                                                     \
        }                                                                               \
    } while (0)

    LOAD_SYM(fn_get_device_list, "ibv_get_device_list");
    LOAD_SYM(fn_free_device_list, "ibv_free_device_list");
    LOAD_SYM(fn_get_device_name, "ibv_get_device_name");
    LOAD_SYM(fn_open_device, "ibv_open_device");
    LOAD_SYM(fn_close_device, "ibv_close_device");
    LOAD_SYM(fn_query_port, "ibv_query_port");
    LOAD_SYM(fn_query_gid, "ibv_query_gid");
    LOAD_SYM(fn_alloc_pd, "ibv_alloc_pd");
    LOAD_SYM(fn_dealloc_pd, "ibv_dealloc_pd");
    LOAD_SYM(fn_create_cq, "ibv_create_cq");
    LOAD_SYM(fn_destroy_cq, "ibv_destroy_cq");
    LOAD_SYM(fn_create_qp, "ibv_create_qp");
    LOAD_SYM(fn_destroy_qp, "ibv_destroy_qp");
    LOAD_SYM(fn_modify_qp, "ibv_modify_qp");
    LOAD_SYM(fn_reg_mr, "ibv_reg_mr");
    LOAD_SYM(fn_dereg_mr, "ibv_dereg_mr");
#undef LOAD_SYM

    *(void **)(&g_api.fn_get_device_guid) = dlsym(g_api.handle, "ibv_get_device_guid");
    *(void **)(&g_api.fn_query_device) = dlsym(g_api.handle, "ibv_query_device");
    *(void **)(&g_api.fn_wc_status_str) = dlsym(g_api.handle, "ibv_wc_status_str");
    g_api.loaded = 1;
}

static int ensure_api(char *err_buf, size_t err_len) {
    pthread_once(&g_api_once, init_api_once);
    if (!g_api.loaded) {
        set_err(err_buf, err_len, "%s", g_api.load_err);
        return -1;
    }
    return 0;
}

static int query_port_compat(struct ibv_context *ctx, uint8_t port, struct ibv_port_attr *pattr) {
    memset(pattr, 0, sizeof(*pattr));
    struct verbs_context *vctx = verbs_get_ctx_op(ctx, query_port);
    if (vctx) {
        return vctx->query_port(ctx, port, pattr, sizeof(*pattr));
    }
    return g_api.fn_query_port(ctx, port, (struct _compat_ibv_port_attr *)pattr);
}

static uint32_t mtu_to_bytes(enum ibv_mtu mtu) {
    switch (mtu) {
        case IBV_MTU_256:  return 256;
        case IBV_MTU_512:  return 512;
        case IBV_MTU_1024: return 1024;
        case IBV_MTU_2048: return 2048;
        case IBV_MTU_4096: return 4096;
        default:           return 4096;
    }
}

static uint32_t width_multiplier(uint8_t active_width) {
    switch (active_width) {
        case 1:  return 1;
        case 2:  return 4;
        case 4:  return 8;
        case 8:  return 12;
        case 16: return 2;
        default: return 0;
    }
}

static uint32_t lane_speed_mbps(uint8_t active_speed) {
    switch (active_speed) {
        case 1:   return 2500;
        case 2:   return 5000;
        case 4:   return 10000;
        case 8:   return 10000;
        case 16:  return 14062;
        case 32:  return 25781;
        case 64:  return 53125;
        case 128: return 106250;
        default:  return 0;
    }
}

static int gid_is_zero(const uint8_t raw[16]) {
    uint8_t acc = 0;
    for (int i = 0; i < 16; i++) acc |= raw[i];
    return acc == 0;
}

static uint8_t classify_gid(uint16_t index, const uint8_t raw[16]) {
    int zero_prefix = 1;
    for (int i = 0; i < 10; i++) {
        if (raw[i] != 0) { zero_prefix = 0; break; }
    }
    if (zero_prefix && raw[10] == 0xff && raw[11] == 0xff) {
        return TBCP_GID_KIND_IPV4_MAPPED;
    }
    if (raw[0] == 0xfe && (raw[1] & 0xc0) == 0x80) {
        return TBCP_GID_KIND_LINK_LOCAL_V6;
    }
    if (index == 0) {
        return TBCP_GID_KIND_NATIVE;
    }
    return TBCP_GID_KIND_OTHER_V6;
}

static uint32_t align_up(uint32_t v, uint32_t align) {
    return (v + align - 1u) & ~(align - 1u);
}

int tbcp_rdma_available(char *err_buf, size_t err_len) {
    return ensure_api(err_buf, err_len) == 0 ? 1 : 0;
}

int tbcp_rdma_list_devices(TbcpDeviceInfo *out, int max_devs, char *err_buf, size_t err_len) {
    if (!out || max_devs <= 0) {
        set_err(err_buf, err_len, "invalid output buffer");
        return -1;
    }
    if (ensure_api(err_buf, err_len) != 0) return -1;

    int num_devs = 0;
    struct ibv_device **devs = g_api.fn_get_device_list(&num_devs);
    if (!devs) {
        set_err(err_buf, err_len, "ibv_get_device_list failed (errno=%d: %s)", errno, strerror(errno));
        return -1;
    }

    int written = 0;
    for (int i = 0; i < num_devs && written < max_devs; i++) {
        TbcpDeviceInfo info;
        memset(&info, 0, sizeof(info));

        const char *name = g_api.fn_get_device_name(devs[i]);
        if (name) {
            snprintf(info.name, sizeof(info.name), "%s", name);
        }
        if (g_api.fn_get_device_guid) {
            info.node_guid = g_api.fn_get_device_guid(devs[i]);
        }

        struct ibv_context *ctx = g_api.fn_open_device(devs[i]);
        if (ctx) {
            struct ibv_device_attr dattr;
            memset(&dattr, 0, sizeof(dattr));
            if (g_api.fn_query_device && g_api.fn_query_device(ctx, &dattr) == 0) {
                info.max_mr_size = dattr.max_mr_size;
                info.max_mr = (uint32_t)(dattr.max_mr > 0 ? dattr.max_mr : 0);
                info.max_qp = (uint32_t)(dattr.max_qp > 0 ? dattr.max_qp : 0);
                info.max_qp_wr = (uint32_t)(dattr.max_qp_wr > 0 ? dattr.max_qp_wr : 0);
                info.max_cqe = (uint32_t)(dattr.max_cqe > 0 ? dattr.max_cqe : 0);
                info.max_sge = (uint32_t)(dattr.max_sge > 0 ? dattr.max_sge : 0);
            }

            struct ibv_port_attr pattr;
            if (query_port_compat(ctx, 1, &pattr) == 0) {
                info.port_state = (uint8_t)pattr.state;
                info.is_active = (pattr.state == IBV_PORT_ACTIVE) ? 1 : 0;
                info.lid = pattr.lid;
                info.max_msg_sz = pattr.max_msg_sz;
                info.active_mtu_bytes = mtu_to_bytes(pattr.active_mtu);
                info.active_speed_mbps =
                    width_multiplier(pattr.active_width) * lane_speed_mbps(pattr.active_speed);

                int gmax = pattr.gid_tbl_len;
                if (gmax > 1024) gmax = 1024;
                for (int g = 0; g < gmax && info.num_gids < TBCP_MAX_GIDS; g++) {
                    union ibv_gid gid;
                    memset(&gid, 0, sizeof(gid));
                    if (g_api.fn_query_gid(ctx, 1, g, &gid) == 0 && !gid_is_zero(gid.raw)) {
                        TbcpGid *dst = &info.gids[info.num_gids++];
                        dst->index = (uint16_t)g;
                        dst->kind = classify_gid((uint16_t)g, gid.raw);
                        memcpy(dst->raw, gid.raw, 16);
                    }
                }
            }
            g_api.fn_close_device(ctx);
        }
        out[written++] = info;
    }

    g_api.fn_free_device_list(devs);
    return written;
}

typedef struct {
    void *base;
    size_t size;
    struct ibv_mr *mr;
} TbcpMrBlock;

typedef struct {
    uint8_t *ptr;
    uint32_t lkey;
} TbcpSlot;

struct TbcpRail {
    char name[TBCP_DEV_NAME_LEN];
    struct ibv_context *ctx;
    struct ibv_pd *pd;
    struct ibv_cq *cq;
    struct ibv_qp *qp;

    uint16_t sgid_index;
    uint32_t local_psn;
    enum ibv_mtu active_mtu;
    uint64_t max_mr_size;
    uint32_t max_msg_sz;

    TbcpMrBlock *blocks;
    uint32_t num_blocks;

    TbcpSlot *slots;
    uint32_t num_slots;
    uint32_t slot_stride;
};

static void reset_qp_quiet(struct ibv_qp *qp) {
    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RESET;
    (void)g_api.fn_modify_qp(qp, &attr, IBV_QP_STATE);
}

void tbcp_rail_close(TbcpRail *rail) {
    if (!rail) return;
    /* Strict libibverbs LIFO teardown required by macOS thunderboltrdma. */
    if (rail->qp) {
        reset_qp_quiet(rail->qp);
        (void)g_api.fn_destroy_qp(rail->qp);
    }
    if (rail->cq) {
        (void)g_api.fn_destroy_cq(rail->cq);
    }
    if (rail->blocks) {
        for (uint32_t i = 0; i < rail->num_blocks; i++) {
            if (rail->blocks[i].mr) {
                (void)g_api.fn_dereg_mr(rail->blocks[i].mr);
            }
        }
    }
    if (rail->pd) {
        (void)g_api.fn_dealloc_pd(rail->pd);
    }
    if (rail->ctx) {
        (void)g_api.fn_close_device(rail->ctx);
    }
    if (rail->blocks) {
        for (uint32_t i = 0; i < rail->num_blocks; i++) {
            free(rail->blocks[i].base);
        }
        free(rail->blocks);
    }
    free(rail->slots);
    free(rail);
}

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
) {
    if (!dev_name || !out_local || num_slots == 0 || slot_bytes == 0) {
        set_err(err_buf, err_len, "invalid arguments to tbcp_rail_open");
        return NULL;
    }
    if (ensure_api(err_buf, err_len) != 0) return NULL;

    int num_devs = 0;
    struct ibv_device **devs = g_api.fn_get_device_list(&num_devs);
    if (!devs) {
        set_err(err_buf, err_len, "ibv_get_device_list failed (errno=%d)", errno);
        return NULL;
    }

    struct ibv_device *found = NULL;
    for (int i = 0; i < num_devs; i++) {
        const char *n = g_api.fn_get_device_name(devs[i]);
        if (n && strcmp(n, dev_name) == 0) {
            found = devs[i];
            break;
        }
    }
    if (!found) {
        g_api.fn_free_device_list(devs);
        set_err(err_buf, err_len, "RDMA device '%s' not found", dev_name);
        return NULL;
    }

    TbcpRail *rail = (TbcpRail *)calloc(1, sizeof(TbcpRail));
    if (!rail) {
        g_api.fn_free_device_list(devs);
        set_err(err_buf, err_len, "out of memory allocating rail");
        return NULL;
    }
    snprintf(rail->name, sizeof(rail->name), "%s", dev_name);
    rail->sgid_index = sgid_index;
    rail->local_psn = psn & 0x00ffffffu;

    rail->ctx = g_api.fn_open_device(found);
    g_api.fn_free_device_list(devs);
    if (!rail->ctx) {
        set_err(err_buf, err_len, "ibv_open_device(%s) failed (errno=%d)", dev_name, errno);
        tbcp_rail_close(rail);
        return NULL;
    }

    struct ibv_device_attr dattr;
    memset(&dattr, 0, sizeof(dattr));
    if (g_api.fn_query_device && g_api.fn_query_device(rail->ctx, &dattr) == 0) {
        rail->max_mr_size = dattr.max_mr_size;
    }
    if (rail->max_mr_size == 0) {
        rail->max_mr_size = 16384000ull;
    }

    struct ibv_port_attr pattr;
    if (query_port_compat(rail->ctx, 1, &pattr) != 0) {
        set_err(err_buf, err_len, "ibv_query_port(%s) failed", dev_name);
        tbcp_rail_close(rail);
        return NULL;
    }
    if (pattr.state != IBV_PORT_ACTIVE) {
        set_err(err_buf, err_len, "%s port 1 is not active (state=%d)", dev_name, (int)pattr.state);
        tbcp_rail_close(rail);
        return NULL;
    }
    rail->active_mtu = pattr.active_mtu ? pattr.active_mtu : IBV_MTU_4096;
    rail->max_msg_sz = pattr.max_msg_sz ? pattr.max_msg_sz : 0x1000000u;

    union ibv_gid gid;
    memset(&gid, 0, sizeof(gid));
    if (g_api.fn_query_gid(rail->ctx, 1, (int)sgid_index, &gid) != 0) {
        set_err(err_buf, err_len, "ibv_query_gid(%s, idx=%u) failed", dev_name, sgid_index);
        tbcp_rail_close(rail);
        return NULL;
    }

    uint32_t stride = align_up(slot_bytes, TBCP_PAGE_ALIGN);
    if ((uint64_t)stride > rail->max_mr_size) {
        set_err(err_buf, err_len, "slot stride %u exceeds %s max_mr_size %llu",
                stride, dev_name, (unsigned long long)rail->max_mr_size);
        tbcp_rail_close(rail);
        return NULL;
    }
    rail->slot_stride = stride;
    rail->num_slots = num_slots;

    rail->pd = g_api.fn_alloc_pd(rail->ctx);
    if (!rail->pd) {
        set_err(err_buf, err_len, "ibv_alloc_pd(%s) failed (errno=%d)", dev_name, errno);
        tbcp_rail_close(rail);
        return NULL;
    }

    if (max_send_wr < 4) max_send_wr = 4;
    if (max_recv_wr < 4) max_recv_wr = 4;
    if (dattr.max_qp_wr > 0) {
        if (max_send_wr > (uint32_t)dattr.max_qp_wr) max_send_wr = (uint32_t)dattr.max_qp_wr;
        if (max_recv_wr > (uint32_t)dattr.max_qp_wr) max_recv_wr = (uint32_t)dattr.max_qp_wr;
    }
    uint32_t cqe = (max_send_wr + max_recv_wr) * 2u;
    if (cqe < 64) cqe = 64;
    if (dattr.max_cqe > 0 && cqe > (uint32_t)dattr.max_cqe) {
        cqe = (uint32_t)dattr.max_cqe;
    }

    rail->cq = g_api.fn_create_cq(rail->ctx, (int)cqe, NULL, NULL, 0);
    if (!rail->cq) {
        set_err(err_buf, err_len, "ibv_create_cq(%s, cqe=%u) failed (errno=%d)",
                dev_name, cqe, errno);
        tbcp_rail_close(rail);
        return NULL;
    }

    struct ibv_qp_init_attr iattr;
    memset(&iattr, 0, sizeof(iattr));
    iattr.qp_context = rail->ctx;
    iattr.send_cq = rail->cq;
    iattr.recv_cq = rail->cq;
    iattr.cap.max_send_wr = max_send_wr;
    iattr.cap.max_recv_wr = max_recv_wr;
    iattr.cap.max_send_sge = 1;
    iattr.cap.max_recv_sge = 1;
    iattr.qp_type = IBV_QPT_UC;

    errno = 0;
    rail->qp = g_api.fn_create_qp(rail->pd, &iattr);
    if (!rail->qp) {
        set_err(err_buf, err_len,
                "ibv_create_qp(%s, UC) failed (errno=%d: %s; port max_qp=%d — is another RDMA app using all QPs?)",
                dev_name, errno, strerror(errno), dattr.max_qp);
        tbcp_rail_close(rail);
        return NULL;
    }

    uint32_t slots_per_mr = (uint32_t)(rail->max_mr_size / (uint64_t)stride);
    if (slots_per_mr == 0) slots_per_mr = 1;
    uint32_t num_blocks = (num_slots + slots_per_mr - 1u) / slots_per_mr;

    rail->blocks = (TbcpMrBlock *)calloc(num_blocks, sizeof(TbcpMrBlock));
    rail->slots = (TbcpSlot *)calloc(num_slots, sizeof(TbcpSlot));
    if (!rail->blocks || !rail->slots) {
        set_err(err_buf, err_len, "out of memory allocating MR metadata");
        tbcp_rail_close(rail);
        return NULL;
    }
    rail->num_blocks = num_blocks;

    int access = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE;
    uint32_t slot_cursor = 0;
    for (uint32_t b = 0; b < num_blocks; b++) {
        uint32_t count = num_slots - slot_cursor;
        if (count > slots_per_mr) count = slots_per_mr;
        size_t block_sz = (size_t)count * (size_t)stride;

        void *mem = NULL;
        int prc = posix_memalign(&mem, TBCP_PAGE_ALIGN, block_sz);
        if (prc != 0 || !mem) {
            set_err(err_buf, err_len, "posix_memalign(%zu) failed: %d", block_sz, prc);
            tbcp_rail_close(rail);
            return NULL;
        }
        memset(mem, 0, block_sz);
        rail->blocks[b].base = mem;
        rail->blocks[b].size = block_sz;

        errno = 0;
        struct ibv_mr *mr = g_api.fn_reg_mr(rail->pd, mem, block_sz, access);
        if (!mr) {
            set_err(err_buf, err_len, "ibv_reg_mr(%s, %zu bytes, block %u/%u) failed (errno=%d: %s)",
                    dev_name, block_sz, b + 1, num_blocks, errno, strerror(errno));
            tbcp_rail_close(rail);
            return NULL;
        }
        rail->blocks[b].mr = mr;

        for (uint32_t k = 0; k < count; k++) {
            rail->slots[slot_cursor].ptr = (uint8_t *)mem + (size_t)k * (size_t)stride;
            rail->slots[slot_cursor].lkey = mr->lkey;
            slot_cursor++;
        }
    }

    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_INIT;
    attr.port_num = 1;
    attr.pkey_index = 0;
    attr.qp_access_flags = access;
    int mask = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
    int rc = g_api.fn_modify_qp(rail->qp, &attr, mask);
    if (rc != 0) {
        set_err(err_buf, err_len, "ibv_modify_qp(%s, INIT) failed: rc=%d (%s)",
                dev_name, rc, strerror(rc));
        tbcp_rail_close(rail);
        return NULL;
    }

    memset(out_local, 0, sizeof(*out_local));
    out_local->qpn = rail->qp->qp_num;
    out_local->psn = rail->local_psn;
    out_local->lid = pattr.lid;
    out_local->sgid_index = sgid_index;
    out_local->active_mtu_enum = (uint32_t)rail->active_mtu;
    memcpy(out_local->gid, gid.raw, 16);
    return rail;
}

int tbcp_rail_connect(TbcpRail *rail, const TbcpEndpoint *remote, char *err_buf, size_t err_len) {
    if (!rail || !remote) {
        set_err(err_buf, err_len, "invalid arguments to tbcp_rail_connect");
        return -1;
    }

    enum ibv_mtu path_mtu = rail->active_mtu;
    if (remote->active_mtu_enum >= (uint32_t)IBV_MTU_256 &&
        remote->active_mtu_enum < (uint32_t)path_mtu) {
        path_mtu = (enum ibv_mtu)remote->active_mtu_enum;
    }

    struct ibv_qp_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTR;
    attr.path_mtu = path_mtu;
    attr.rq_psn = remote->psn & 0x00ffffffu;
    attr.dest_qp_num = remote->qpn;
    attr.ah_attr.dlid = remote->lid;
    attr.ah_attr.sl = 0;
    attr.ah_attr.src_path_bits = 0;
    attr.ah_attr.port_num = 1;
    if (!gid_is_zero(remote->gid)) {
        attr.ah_attr.is_global = 1;
        attr.ah_attr.grh.hop_limit = 1;
        memcpy(attr.ah_attr.grh.dgid.raw, remote->gid, 16);
        attr.ah_attr.grh.sgid_index = (uint8_t)rail->sgid_index;
    }

    int mask = IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN;
    int rc = g_api.fn_modify_qp(rail->qp, &attr, mask);
    if (rc != 0) {
        set_err(err_buf, err_len, "ibv_modify_qp(%s, RTR, sgid=%u, dqpn=%u) failed: rc=%d (%s)",
                rail->name, rail->sgid_index, remote->qpn, rc, strerror(rc));
        return -1;
    }

    memset(&attr, 0, sizeof(attr));
    attr.qp_state = IBV_QPS_RTS;
    attr.sq_psn = rail->local_psn & 0x00ffffffu;
    mask = IBV_QP_STATE | IBV_QP_SQ_PSN;
    rc = g_api.fn_modify_qp(rail->qp, &attr, mask);
    if (rc != 0) {
        set_err(err_buf, err_len, "ibv_modify_qp(%s, RTS) failed: rc=%d (%s)",
                rail->name, rc, strerror(rc));
        return -1;
    }
    return 0;
}

uint8_t *tbcp_rail_slot_ptr(TbcpRail *rail, uint32_t slot_idx) {
    if (!rail || slot_idx >= rail->num_slots) return NULL;
    return rail->slots[slot_idx].ptr;
}

uint32_t tbcp_rail_slot_stride(const TbcpRail *rail) { return rail ? rail->slot_stride : 0; }
uint32_t tbcp_rail_num_slots(const TbcpRail *rail) { return rail ? rail->num_slots : 0; }
uint32_t tbcp_rail_num_mrs(const TbcpRail *rail) { return rail ? rail->num_blocks : 0; }
uint64_t tbcp_rail_max_mr_size(const TbcpRail *rail) { return rail ? rail->max_mr_size : 0; }
uint32_t tbcp_rail_max_msg_sz(const TbcpRail *rail) { return rail ? rail->max_msg_sz : 0; }

#define TBCP_BATCH_STACK 64

int tbcp_rail_post_send_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count) {
    if (!rail || !reqs || count == 0) return 0;
    uint32_t offset = 0;
    while (offset < count) {
        uint32_t n = count - offset;
        if (n > TBCP_BATCH_STACK) n = TBCP_BATCH_STACK;
        struct ibv_sge sges[TBCP_BATCH_STACK];
        struct ibv_send_wr wrs[TBCP_BATCH_STACK];
        for (uint32_t i = 0; i < n; i++) {
            const TbcpWorkReq *r = &reqs[offset + i];
            if (r->slot_idx >= rail->num_slots || r->length > rail->slot_stride) {
                return -EINVAL;
            }
            sges[i].addr = (uint64_t)(uintptr_t)rail->slots[r->slot_idx].ptr;
            sges[i].length = r->length;
            sges[i].lkey = rail->slots[r->slot_idx].lkey;

            memset(&wrs[i], 0, sizeof(wrs[i]));
            wrs[i].wr_id = r->wr_id;
            wrs[i].sg_list = &sges[i];
            wrs[i].num_sge = 1;
            wrs[i].opcode = IBV_WR_SEND;
            wrs[i].send_flags = IBV_SEND_SIGNALED;
            wrs[i].next = (i + 1 < n) ? &wrs[i + 1] : NULL;
        }
        struct ibv_send_wr *bad = NULL;
        int rc = ibv_post_send(rail->qp, &wrs[0], &bad);
        if (rc != 0) return rc > 0 ? -rc : rc;
        offset += n;
    }
    return 0;
}

int tbcp_rail_post_recv_batch(TbcpRail *rail, const TbcpWorkReq *reqs, uint32_t count) {
    if (!rail || !reqs || count == 0) return 0;
    uint32_t offset = 0;
    while (offset < count) {
        uint32_t n = count - offset;
        if (n > TBCP_BATCH_STACK) n = TBCP_BATCH_STACK;
        struct ibv_sge sges[TBCP_BATCH_STACK];
        struct ibv_recv_wr wrs[TBCP_BATCH_STACK];
        for (uint32_t i = 0; i < n; i++) {
            const TbcpWorkReq *r = &reqs[offset + i];
            if (r->slot_idx >= rail->num_slots || r->length > rail->slot_stride) {
                return -EINVAL;
            }
            sges[i].addr = (uint64_t)(uintptr_t)rail->slots[r->slot_idx].ptr;
            sges[i].length = r->length;
            sges[i].lkey = rail->slots[r->slot_idx].lkey;

            memset(&wrs[i], 0, sizeof(wrs[i]));
            wrs[i].wr_id = r->wr_id;
            wrs[i].sg_list = &sges[i];
            wrs[i].num_sge = 1;
            wrs[i].next = (i + 1 < n) ? &wrs[i + 1] : NULL;
        }
        struct ibv_recv_wr *bad = NULL;
        int rc = ibv_post_recv(rail->qp, &wrs[0], &bad);
        if (rc != 0) return rc > 0 ? -rc : rc;
        offset += n;
    }
    return 0;
}

int tbcp_rail_poll_cq(TbcpRail *rail, TbcpWc *out, int max_wc) {
    if (!rail || !out || max_wc <= 0) return 0;
    if (max_wc > TBCP_BATCH_STACK) max_wc = TBCP_BATCH_STACK;
    struct ibv_wc wcs[TBCP_BATCH_STACK];
    int n = ibv_poll_cq(rail->cq, max_wc, wcs);
    if (n <= 0) return n;
    for (int i = 0; i < n; i++) {
        out[i].wr_id = wcs[i].wr_id;
        out[i].status = (uint32_t)wcs[i].status;
        if (wcs[i].opcode == IBV_WC_SEND) {
            out[i].opcode = TBCP_WC_OP_SEND;
        } else if (wcs[i].opcode == IBV_WC_RECV) {
            out[i].opcode = TBCP_WC_OP_RECV;
        } else {
            out[i].opcode = TBCP_WC_OP_OTHER;
        }
        out[i].byte_len = wcs[i].byte_len;
        out[i]._pad = 0;
    }
    return n;
}

const char *tbcp_wc_status_str(uint32_t status) {
    if (ensure_api(NULL, 0) == 0 && g_api.fn_wc_status_str) {
        return g_api.fn_wc_status_str((enum ibv_wc_status)status);
    }
    return status == 0 ? "success" : "error";
}

#endif /* TBCP_HAS_VERBS_H */

// A Host URMA simplex endpoint. Only metadata is exchanged by the caller.
#include <urma_api.h>

#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

struct endpoint {
    urma_context_t *context;
    urma_jfc_t *cq;
    urma_jfr_t *target;
    urma_jfs_t *send;
    urma_target_jetty_t *peer;
    urma_target_seg_t *remote;
};

struct local_region {
    urma_token_id_t *key;
    urma_target_seg_t *memory;
};

struct grant {
    urma_rjfr_t target;
    urma_seg_t memory;
    urma_token_t token;
};

size_t run08_ub_grant_bytes(void)
{
    return sizeof(struct grant);
}

static int fail(const char *call)
{
    fprintf(stderr, "Host URMA %s failed (errno %d)\n", call, errno);
    return -1;
}

static uint32_t remote_access(bool write)
{
    return write ? URMA_ACCESS_READ | URMA_ACCESS_WRITE : URMA_ACCESS_READ;
}

static int forget_remote(struct endpoint *ep)
{
    if (ep->remote) {
        int rc = urma_unimport_seg(ep->remote);
        if (rc) return rc;
        ep->remote = NULL;
    }
    if (ep->peer) {
        int rc = urma_unimport_jfr(ep->peer);
        if (rc) return rc;
        ep->peer = NULL;
    }
    return 0;
}

int run08_ub_close(struct endpoint *ep)
{
    int rc;
    if (ep->send && (rc = urma_delete_jfs(ep->send))) return rc;
    if ((rc = forget_remote(ep))) return rc;
    if (ep->target && (rc = urma_delete_jfr(ep->target))) return rc;
    if (ep->cq && (rc = urma_delete_jfc(ep->cq))) return rc;
    if (ep->context && (rc = urma_delete_context(ep->context))) return rc;
    free(ep);
    return urma_uninit();
}

int run08_ub_open(char *name, bool receiver, struct endpoint **out)
{
    urma_init_attr_t attr = {0};
    int rc = urma_init(&attr);
    if (rc) return rc;
    struct endpoint *ep = calloc(1, sizeof(*ep));
    if (!ep) {
        urma_uninit();
        return -ENOMEM;
    }
    const char *step = "UB device lookup";
    urma_device_t *device = urma_get_device_by_name(name);
    if (!device || device->type != URMA_TRANSPORT_UB) goto failed;

    step = "create context";
    ep->context = urma_create_context(device, 0);
    if (!ep->context) goto failed;

    step = "create completion queue";
    urma_jfc_cfg_t cq = {.depth = 8};
    ep->cq = urma_create_jfc(ep->context, &cq);
    if (!ep->cq) goto failed;

    if (receiver) {
        step = "create receive endpoint";
        urma_jfr_cfg_t cfg = {.depth = 8, .trans_mode = URMA_TM_RM, .max_sge = 1,
                              .min_rnr_timer = 12, .jfc = ep->cq};
        ep->target = urma_create_jfr(ep->context, &cfg);
        if (!ep->target) goto failed;
    } else {
        step = "create send queue";
        urma_jfs_cfg_t cfg = {.depth = 8, .trans_mode = URMA_TM_RM, .priority = 0,
                              .max_sge = 1, .max_rsge = 1, .rnr_retry = 3,
                              .err_timeout = 15, .jfc = ep->cq};
        ep->send = urma_create_jfs(ep->context, &cfg);
        if (!ep->send) goto failed;
    }
    *out = ep;
    return 0;

failed:
    rc = fail(step);
    run08_ub_close(ep);
    return rc;
}

int run08_ub_register(struct endpoint *ep, uintptr_t addr, uint64_t bytes, bool write,
                      uint32_t token, struct local_region **out, void *exported)
{
    struct local_region *region = calloc(1, sizeof(*region));
    if (!region) return -ENOMEM;
    region->key = urma_alloc_token_id(ep->context);
    if (!region->key) {
        free(region);
        return fail("allocate memory token");
    }
    urma_seg_cfg_t cfg = {.va = addr, .len = bytes, .token_id = region->key, .token_value = {.token = token}};
    cfg.flag.bs.token_id_valid = 1;
    cfg.flag.bs.token_policy = ep->target ? 1 : 0;
    cfg.flag.bs.access = ep->target ? remote_access(write) : URMA_ACCESS_LOCAL_ONLY;
    region->memory = urma_register_seg(ep->context, &cfg);
    if (!region->memory) {
        int rc = fail("register DDR segment");
        urma_free_token_id(region->key);
        free(region);
        return rc;
    }
    if (exported) {
        struct grant desc = {0};
        desc.target.jfr_id = ep->target->jfr_id;
        desc.target.trans_mode = URMA_TM_RM;
        desc.target.tp_type = URMA_CTP;
        desc.memory = region->memory->seg;
        desc.token = cfg.token_value;
        memcpy(exported, &desc, sizeof(desc));
    }
    *out = region;
    return 0;
}

int run08_ub_unregister(struct local_region *region)
{
    int rc;
    if (region->memory) {
        if ((rc = urma_unregister_seg(region->memory))) return rc;
        region->memory = NULL;
    }
    if ((rc = urma_free_token_id(region->key))) return rc;
    free(region);
    return 0;
}

static int await_completion(urma_jfc_t *cq)
{
    struct timespec start, now;
    const struct timespec pause = {.tv_nsec = 100000};
    clock_gettime(CLOCK_MONOTONIC, &start);
    do {
        urma_cr_t completion = {0};
        int n = urma_poll_jfc(cq, 1, &completion);
        if (n < 0) return -EIO;
        if (n) {
            if (completion.status != URMA_CR_SUCCESS || completion.user_ctx != 1) {
                fprintf(stderr, "Host URMA completion status %d\n", completion.status);
                return -EIO;
            }
            return 0;
        }
        nanosleep(&pause, NULL);
        clock_gettime(CLOCK_MONOTONIC, &now);
    } while ((now.tv_sec - start.tv_sec) * 1000000000LL + now.tv_nsec - start.tv_nsec < 5000000000LL);
    return -ETIMEDOUT;
}

int run08_ub_copy(struct endpoint *ep, struct local_region *local, const void *exported,
                  bool write, uint32_t bytes)
{
    struct grant desc;
    memcpy(&desc, exported, sizeof(desc));
    if (ep->peer || ep->remote || !bytes || bytes != desc.memory.len || bytes > local->memory->seg.len ||
        desc.target.tp_type != URMA_CTP || desc.target.trans_mode != URMA_TM_RM) return -EINVAL;

    urma_token_t receiver_token = {0};
    ep->peer = urma_import_jfr(ep->context, &desc.target, &receiver_token);
    if (!ep->peer) return fail("import Host UB endpoint");
    urma_import_seg_flag_t access = {0};
    access.bs.access = remote_access(write);
    ep->remote = urma_import_seg(ep->context, &desc.memory, &desc.token, 0, access);
    if (!ep->remote) {
        forget_remote(ep);
        return fail("import DDR segment");
    }

    urma_jfs_wr_flag_t flags = {.bs.complete_enable = 1};
    uint64_t here = local->memory->seg.ubva.va, there = desc.memory.ubva.va;
    int rc = write ? urma_write(ep->send, ep->peer, ep->remote, local->memory, there, here, bytes, flags, 1)
                   : urma_read(ep->send, ep->peer, local->memory, ep->remote, here, there, bytes, flags, 1);
    if (rc) return rc;
    rc = await_completion(ep->cq);
    return rc ? rc : forget_remote(ep);
}

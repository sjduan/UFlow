/* Keep the accepted Host UB implementation and add a scoped mapping probe. */
#include "../../a5_ddr_pool/native/host_ub.c"
#include <stdatomic.h>

static bool cpu_range(uint64_t address, uint64_t bytes, bool write)
{
    if (!address || !bytes || bytes > UINT64_MAX - address) return false;
    FILE *maps = fopen("/proc/self/maps", "r");
    if (!maps) return false;
    char line[512];
    bool allowed = false;
    while (fgets(line, sizeof(line), maps)) {
        unsigned long long start, end;
        char permissions[5];
        if (sscanf(line, "%llx-%llx %4s", &start, &end, permissions) == 3
            && start <= address && address + bytes <= end
            && permissions[0] == 'r' && (!write || permissions[1] == 'w')) {
            allowed = true;
            break;
        }
    }
    fclose(maps);
    return allowed;
}

int run08_cpu_mapping_probe(struct endpoint *ep, const void *exported, bool write,
                            unsigned *evidence)
{
    struct grant desc;
    memcpy(&desc, exported, sizeof(desc));
    *evidence = 0;
    if (ep->peer || ep->remote || !desc.memory.len || desc.target.tp_type != URMA_CTP) return -EINVAL;
    urma_import_seg_flag_t access = {0};
    access.bs.access = remote_access(write);
    access.bs.mapping = 1;
    errno = 0;
    ep->remote = urma_import_seg(ep->context, &desc.memory, &desc.token, 0, access);
    if (!ep->remote) return -(errno == 0 ? EOPNOTSUPP : errno);
    *evidence |= 1;
    if (ep->remote->mva) *evidence |= 2;
    if (ep->remote->mva != desc.memory.ubva.va && cpu_range(ep->remote->mva, desc.memory.len, write)) {
        *evidence |= 4;
        return 0;
    }
    return forget_remote(ep);
}

int run08_cpu_copy(struct endpoint *ep, uintptr_t local, uint64_t bytes, bool write)
{
    if (!ep->remote || bytes != ep->remote->seg.len || bytes % sizeof(uint64_t)
        || local % sizeof(uint64_t) || ep->remote->mva % sizeof(uint64_t)
        || !cpu_range(ep->remote->mva, bytes, write)) return -EINVAL;
    volatile uint64_t *here = (volatile uint64_t *)local;
    volatile uint64_t *there = (volatile uint64_t *)ep->remote->mva;
    for (uint64_t i = 0; i < bytes / sizeof(uint64_t); ++i) {
        if (write) there[i] = here[i];
        else here[i] = there[i];
    }
    atomic_thread_fence(memory_order_seq_cst);
    return 0;
}

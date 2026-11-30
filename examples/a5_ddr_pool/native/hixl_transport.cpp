// Host-invoked HIXL control of the physical A5 DDR-to-HBM directions.
// The separately compiled AIV path is responsible for device initiation.
#include <cstdint>
#include <cstdio>
#include <map>
#include <string>
#include <vector>

#include "acl/acl.h"
#include "hixl/hixl.h"

namespace {
constexpr size_t LEASE_BYTES = 65536;
constexpr size_t TRANSFER_BYTES = 1024;
constexpr uint64_t SOURCE_OFFSET = 2048;
constexpr uint64_t TARGET_OFFSET = 512;

struct Context {
    bool acl = false;
    aclrtContext runtime = nullptr;
    hixl::Hixl *link = nullptr;
    hixl::MemHandle registrations[2] = {};
    void *hbm[2] = {};
    std::string peer;
    bool connected = false;
};

Context context;

int report(const char *step, int rc)
{
    std::printf("HIXL %s code=%d\n", step, rc);
    std::fflush(stdout);
    return rc;
}

#define CALL(expression) do { const int rc = report(#expression, (expression)); if (rc) return rc; } while (0)
} // namespace

extern "C" int run08_hixl_abi()
{
    return 1;
}

extern "C" int run08_hixl_setup(int device, int rank, const char *endpoint, void *source, void *target)
{
    CALL(aclInit(nullptr));
    context.acl = true;
    CALL(aclrtCreateContext(&context.runtime, device));
    CALL(aclrtSetCurrentContext(context.runtime));
    context.link = new hixl::Hixl();
    std::map<hixl::AscendString, hixl::AscendString> opts;
    opts[hixl::OPTION_GLOBAL_RESOURCE_CONFIG] =
        R"({"comm_resource_config.protocol_desc":["ub_ctp:device"]})";
    CALL(context.link->Initialize(endpoint, opts));
    for (unsigned i = 0; i < 2; ++i) {
        hixl::MemDesc mem{};
        mem.len = LEASE_BYTES;
        if (rank == 0) {
            CALL(aclrtMalloc(&context.hbm[i], LEASE_BYTES, ACL_MEM_MALLOC_HUGE_FIRST));
            mem.addr = reinterpret_cast<uintptr_t>(context.hbm[i]);
        } else {
            mem.addr = reinterpret_cast<uintptr_t>(i == 0 ? source : target);
        }
        const int rc = context.link->RegisterMem(mem, rank == 0 ? hixl::MEM_DEVICE : hixl::MEM_HOST,
                                                 context.registrations[i]);
        if (report(rank == 0 ? "RegisterMem(MEM_DEVICE)" : "RegisterMem(MEM_HOST original DDR)", rc)) return rc;
    }
    return 0;
}

extern "C" int run08_hixl_connect(const char *remote)
{
    context.peer = remote;
    CALL(context.link->Connect(context.peer.c_str(), 25000));
    context.connected = true;
    return 0;
}

extern "C" int run08_hixl_transfer(int store, uint64_t peer_addr, void *host_validation)
{
    if (!context.connected || !peer_addr || !host_validation) return -1;
    void *buffer = context.hbm[store ? 1 : 0];
    if (store) {
        CALL(aclrtMemcpy(buffer, LEASE_BYTES, host_validation, TRANSFER_BYTES, ACL_MEMCPY_HOST_TO_DEVICE));
    }
    hixl::TransferOpDesc desc{};
    desc.local_addr = reinterpret_cast<uintptr_t>(buffer);
    desc.remote_addr = peer_addr + (store ? TARGET_OFFSET : SOURCE_OFFSET);
    desc.len = TRANSFER_BYTES;
    CALL(context.link->TransferSync(context.peer.c_str(), store ? hixl::WRITE : hixl::READ, {desc}, 20000));
    if (!store) {
        CALL(aclrtMemcpy(host_validation, TRANSFER_BYTES, buffer, TRANSFER_BYTES, ACL_MEMCPY_DEVICE_TO_HOST));
    }
    return 0;
}

extern "C" int run08_hixl_fini()
{
    if (context.connected) CALL(context.link->Disconnect(context.peer.c_str(), 12000));
    if (context.link) {
        for (auto registration : context.registrations) {
            if (registration) CALL(context.link->DeregisterMem(registration));
        }
        context.link->Finalize();
        delete context.link;
    }
    for (auto hbm : context.hbm) {
        if (hbm) CALL(aclrtFree(hbm));
    }
    if (context.runtime) CALL(aclrtDestroyContext(context.runtime));
    if (context.acl) CALL(aclFinalize());
    context = {};
    return 0;
}

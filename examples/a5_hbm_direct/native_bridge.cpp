// Demo 2 CANN boundary. The caller binds the original Simpler rank context.
// No ACL initialization, allocation, cross-process mapping or staging here.
#include <acl/acl.h>
#include <cs/hixl_cs.h>
#include <graph/ascend_string.h>
#include <hcomm/hcomm_res.h>

#include <cstdint>
#include <cstring>
#include <vector>

namespace hixl {
uint32_t TransLocalCommRes(int32_t physical_device, ge::AscendString &out);
}

namespace {
constexpr uint32_t kTimeoutMs = 12000;
constexpr int32_t kBadDescriptor = -2001;
constexpr int32_t kWrongContext = -2002;
constexpr int32_t kUnmatchedEid = -2003;
constexpr int32_t kWrongRemoteRegion = -2004;

bool device_ctp(const EndpointDesc &desc) {
    return desc.protocol == COMM_PROTOCOL_UBC_CTP && desc.commAddr.type == COMM_ADDR_TYPE_EID
        && desc.loc.locType == ENDPOINT_LOC_TYPE_DEVICE;
}

constexpr char kRegionTag[] = "run08-owner-vmm";
}

extern "C" {

uint32_t demo_endpoint_size() {
    return sizeof(EndpointDesc);
}

int32_t demo_context(void **context, int32_t *logical, int32_t *physical) {
    aclrtContext current = nullptr;
    if (auto rc = aclrtGetCurrentContext(&current); rc != ACL_SUCCESS) return rc;
    if (current == nullptr) return kWrongContext;
    if (auto rc = aclrtGetDevice(logical); rc != ACL_SUCCESS) return rc;
    if (auto rc = aclrtGetPhyDevIdByLogicDevId(*logical, physical); rc != ACL_SUCCESS) return rc;
    *context = current;
    return 0;
}

int32_t demo_bind_context(void *context) {
    if (context == nullptr) return kWrongContext;
    return aclrtSetCurrentContext(static_cast<aclrtContext>(context));
}

int32_t demo_topology(int32_t physical, char *out, uint32_t capacity) {
    ge::AscendString json;
    if (auto rc = hixl::TransLocalCommRes(physical, json); rc != 0) return static_cast<int32_t>(rc);
    const char *raw = json.GetString();
    if (raw == nullptr || std::strlen(raw) >= capacity) return kBadDescriptor;
    std::memcpy(out, raw, std::strlen(raw) + 1);
    return 0;
}

int32_t demo_select_endpoint(int32_t logical, int32_t physical, const uint8_t *eid, void *out) {
    uint32_t count = 0;
    if (auto rc = HcommEndpointGetDescNum(logical, &count); rc != 0) return rc;
    if (count == 0 || count > 256) return kBadDescriptor;
    std::vector<EndpointDesc> list(count);
    if (auto rc = HcommEndpointGetDescs(logical, &count, list.data()); rc != 0) return rc;
    if (count > list.size()) return kBadDescriptor;
    const EndpointDesc *selected = nullptr;
    for (uint32_t i = 0; i < count; ++i) {
        const auto &entry = list[i];
        if (!device_ctp(entry) || entry.loc.device.devPhyId != static_cast<uint32_t>(physical)
            || std::memcmp(entry.commAddr.eid, eid, sizeof(entry.commAddr.eid)) != 0) {
            continue;
        }
        if (selected != nullptr) return kUnmatchedEid;
        selected = &entry;
    }
    if (selected == nullptr) return kUnmatchedEid;
    std::memcpy(out, selected, sizeof(*selected));
    return 0;
}

int32_t demo_copy(void *destination, const void *source, uint64_t bytes, uint32_t direction) {
    if ((direction != ACL_MEMCPY_HOST_TO_DEVICE && direction != ACL_MEMCPY_DEVICE_TO_HOST)
        || destination == nullptr || source == nullptr || bytes != 12288) return kBadDescriptor;
    return aclrtMemcpy(destination, bytes, source, bytes, static_cast<aclrtMemcpyKind>(direction));
}

int32_t demo_create(bool receiver, const EndpointDesc *local, const EndpointDesc *remote,
                    const char *server_ip, uint32_t port, void **handle) {
    if (!device_ctp(*local) || (!receiver && (remote == nullptr || !device_ctp(*remote)))) {
        return kBadDescriptor;
    }
    if (receiver) {
        HixlServerDesc desc{};
        desc.endpoint_list = local;
        desc.endpoint_list_num = 1;
        desc.server_ip = server_ip;
        desc.server_port = port;
        const HixlServerConfig config{};
        return HixlCSServerCreate(&desc, &config, handle);
    }
    HixlClientDesc desc{};
    desc.local_endpoint = local;
    desc.remote_endpoint = remote;
    desc.server_ip = server_ip;
    desc.server_port = port;
    const HixlClientConfig config{};
    return HixlCSClientCreate(&desc, &config, handle);
}

int32_t demo_register(bool receiver, void *handle, uint64_t address, uint64_t bytes, void **mem) {
    const CommMem backing{COMM_MEM_TYPE_DEVICE, reinterpret_cast<void *>(address), bytes};
    if (receiver) return HixlCSServerRegMem(handle, kRegionTag, &backing, mem);
    return HixlCSClientRegMem(handle, kRegionTag, &backing, mem);
}

int32_t demo_listen(void *server) {
    return HixlCSServerListen(server, 1);
}

int32_t demo_connect(void *client) {
    return HixlCSClientConnect(client, kTimeoutMs);
}

int32_t demo_check_remote(void *client, uint64_t address, uint64_t bytes) {
    CommMem *list = nullptr;
    char **tags = nullptr;
    uint32_t count = 0;
    if (auto rc = HixlCSClientGetRemoteMem(client, &list, &tags, &count, kTimeoutMs); rc != 0) return rc;
    if (list == nullptr || tags == nullptr) return kWrongRemoteRegion;
    // HIXL can also publish its own device completion flag in this list.
    bool matched = false;
    for (uint32_t i = 0; i < count; ++i) {
        if (tags[i] == nullptr || std::strcmp(tags[i], kRegionTag) != 0) continue;
        if (matched || list[i].type != COMM_MEM_TYPE_DEVICE
            || reinterpret_cast<uintptr_t>(list[i].addr) != address || list[i].size != bytes) {
            return kWrongRemoteRegion;
        }
        matched = true;
    }
    return matched ? 0 : kWrongRemoteRegion;
}

int32_t demo_put(void *client, const uint64_t *source, const uint64_t *destination,
                 const uint64_t *sizes, uint32_t count) {
    if (count == 0 || count > 32) return kBadDescriptor;
    std::vector<HixlOneSideOpDesc> ops;
    for (uint32_t i = 0; i < count; ++i) {
        ops.push_back({reinterpret_cast<void *>(destination[i]), reinterpret_cast<void *>(source[i]), sizes[i]});
    }
    return HixlCSClientBatchPutSync(client, count, ops.data(), kTimeoutMs);
}

int32_t demo_unregister(bool receiver, void *handle, void *mem) {
    if (receiver) return HixlCSServerUnregMem(handle, mem);
    return HixlCSClientUnregMem(handle, mem);
}

int32_t demo_destroy(bool receiver, void *handle) {
    if (receiver) return HixlCSServerDestroy(handle);
    return HixlCSClientDestroy(handle);
}

}  // extern "C"

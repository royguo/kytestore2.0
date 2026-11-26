#include "kyte/root/client.h"
#include "kytestore/c/client.h"
#include <cstring>

kytestore_status_t kytestore_client_resolve_disk(void* context, const char* node, const char* disk,
                                                 uint64_t timeout, kytestore_target_endpoint_t* out,
                                                 kytestore_error_t* error) {
  if (!context || !node || !disk || !out || !timeout) return KYTESTORE_INVALID_ARGUMENT;
  const auto& config = *static_cast<const kytestore_resolver_config_t*>(context);
  if (!config.rootserver_seeds || !config.namespace_id) return KYTESTORE_INVALID_ARGUMENT;
  try {
    using namespace kyte::root;
    kyte::v2::local::IoDeadline deadline(timeout);
    std::vector<ChunkServerEndpoint> seeds;
    auto s = MembershipPolicy::ParseEndpoints(config.rootserver_seeds, seeds);
    if (!s.ok()) return KYTESTORE_INVALID_ARGUMENT;
    RootServerClient client(std::move(seeds), PhotonRootTransport);
    ServiceDirectory view;
    s = client.Discover(view, deadline.Remaining());
    if (s.ok() && view.namespace_id != config.namespace_id) return KYTESTORE_NAMESPACE_MISMATCH;
    ChunkServerEndpoint endpoint;
    if (s.ok()) s = client.Resolve(node, disk, endpoint, deadline.Remaining());
    if (!s.ok()) {
      if (error) {
        auto n = s.message.copy(error->message, sizeof(error->message) - 1);
        error->message[n] = 0;
        error->cause_code = static_cast<uint32_t>(s.cause);
      }
      return static_cast<kytestore_status_t>(s.code);
    }
    if (endpoint.ip.size() >= sizeof(out->ip)) return KYTESTORE_PROTOCOL_ERROR;
    std::memcpy(out->ip, endpoint.ip.c_str(), endpoint.ip.size() + 1);
    out->port = endpoint.port;
    return KYTESTORE_OK;
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    return KYTESTORE_INTERNAL;
  }
}

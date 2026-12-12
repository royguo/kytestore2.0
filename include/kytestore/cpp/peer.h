#pragma once
#include <functional>

#include "kytestore/c/peer.h"
#include "kytestore/cpp/topology.h"

namespace kytestore {
using PeerOptions = kytestore_peer_options_t;
using PeerInfo = kytestore_peer_info_t;
class PeerConnection {
 public:
  using Handler = std::function<Status(uint64_t source_sdk_id, std::string_view request, std::string& response)>;
  PeerConnection() = default;
  PeerConnection(const PeerConnection&) = delete;
  PeerConnection& operator=(const PeerConnection&) = delete;
  ~PeerConnection() { Close(); }
  Status Open(const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler) {
    return Start(kytestore_blob_peer_open, sdk, scope, options, std::move(handler));
  }
  // Load routes during Open, then refresh in the background. Both sides of a call use local snapshots.
  Status OpenWithBackgroundRoutes(const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler) {
    return Start(kytestore_blob_peer_open_background, sdk, scope, options, std::move(handler));
  }
  // Same election as TopologySnapshot::BucketOwner. A missing or expired route returns UNAVAILABLE.
  Status CachedOwner(uint64_t bucket, uint64_t& sdk_id) const {
    return detail::BlobStatus(kytestore_blob_peer_cached_owner(peer_, bucket, &sdk_id));
  }
  PeerInfo Info() const { return kytestore_blob_peer_info(peer_); }
  Status Call(uint64_t sdk_id, std::string_view request, std::string& response) const {
    kytestore_peer_bytes_t raw{};
    auto status = detail::BlobStatus(kytestore_blob_peer_call(peer_, sdk_id, detail::BlobView(request), &raw));
    if (status.ok()) {
      try {
        response.assign(raw.data ? raw.data : "", raw.size);
      } catch (const std::bad_alloc&) {
        status = detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
      }
    }
    kytestore_blob_peer_bytes_free(&raw);
    return status;
  }
  void Close() {
    kytestore_blob_peer_close(std::exchange(peer_, nullptr));
    handler_ = {};
  }

 private:
  Status Start(decltype(&kytestore_blob_peer_open) open, const Sdk& sdk, const TopologyScope& scope,
               PeerOptions options, Handler handler) {
    if (peer_ || !handler) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    handler_ = std::move(handler);
    auto status = detail::BlobStatus(open(sdk.NativeHandle(), scope.Native(), options, Dispatch, this, &peer_));
    if (!status.ok()) handler_ = {};
    return status;
  }
  static kytestore_blob_status_t Dispatch(void* self, uint64_t id, kytestore_blob_string_view_t req,
                                          kytestore_peer_reply_t* out) noexcept {
    try {
      std::string data;
      const auto s = static_cast<PeerConnection*>(self)->handler_(id, {req.data, req.size}, data);
      if (!s.ok()) return {s.code, s.cause_code};
      return kytestore_blob_peer_reply_set(out, detail::BlobView(data));
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  Handler handler_;                   // Plugin callback retained until all listener workers have stopped.
  kytestore_peer_t* peer_ = nullptr;  // Owned opt-in runtime.
};
}  // namespace kytestore

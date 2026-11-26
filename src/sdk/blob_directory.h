#pragma once
#include "blob_condition.h"
#include "blob_deadline.h"
#include "kyte/protocol/meta_catalog.h"
#include "kyte/protocol/meta_io.h"
#include "kyte/root/client.h"
#include <memory>
#include <condition_variable>

namespace kytestore::blob {
class BlobDirectory {
 public:
  BlobDirectory(memory::InstanceBudget& memory, std::vector<ChunkServerEndpoint> roots, uint32_t timeout_ms,
                kyte::control::RetryOptions retries = {})
      : memory_(memory), roots_(roots, kyte::root::NativeRootTransport, retries),
        timeout_us_(uint64_t(timeout_ms) * 1000),
        metas_(kyte::control::Service::Meta, retries),
        refresh_backoff_us_(retries.initial_cooldown_us) {
    for (const auto& ep : roots) {
      if (!root_seeds_.empty()) root_seeds_ += ',';
      root_seeds_ += ep.ip + ":" + std::to_string(ep.port);
    }
  }
  const char* RootSeeds() const {
    return root_seeds_.c_str();
  }
  client::Result Catalog(kyte::protocol::MetaCatalogWire::Op, BlobCreateOptions, BlobId&);
  using Wire = kyte::protocol::MetaIoWire;
  using Lease = memory::InstanceBudget::Lease;
  Status OpenRead(BlobId id, kyte::meta::BlobReadMap& map, Lease& retained);
  Status Remove(BlobId, std::optional<std::string_view> name);
  template <class Output, class... Input>
  Status Request(Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    kyte::meta::OperationId id{};
    return RequestWithId(id, op, blob, out, input...);
  }
  template <class Output, class... Input>
  Status RequestWithId(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    return DecodeRequest(id, op, blob, nullptr, out, input...);
  }
  template <class Output, class... Input>
  Status RequestRetained(Lease& retained, Wire::Op op, BlobId blob, Output& out, const Input&... input) {
    kyte::meta::OperationId id{};
    return DecodeRequest(id, op, blob, &retained, out, input...);
  }
  template <class Output, class... Input>
  Status DecodeRequest(kyte::meta::OperationId& id, Wire::Op op, BlobId blob, Lease* retained,
                       Output& out, const Input&... input) {
    bool received = false;
    try {
      Lease encoded(memory_), decoded_memory(memory_);
      kyte::meta::RowWriter w;
      w(input...);
      std::string body;
      encoded.Grow(w.data.capacity() + 32);
      auto status = Exchange(op, blob, id, w.data, body, encoded);
      if (!status.ok()) return status;
      received = true;
      kyte::meta::RowReader r(body, &decoded_memory);
      Output decoded{};
      r(decoded);
      if (!r.bytes.empty()) kyte::meta::RecordFormat::Invalid();
      out = std::move(decoded);
      if (retained) *retained = std::move(decoded_memory);
      return {};
    } catch (const std::bad_alloc&) {
      if (received && Wire::Mutation(op)) return {KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_OUT_OF_MEMORY};
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    } catch (const kyte::meta::StoreFailure&) {
      if (received && Wire::Mutation(op)) return {KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_PROTOCOL_ERROR};
      return {KYTESTORE_PROTOCOL_ERROR, "invalid metadata result"};
    }
  }
  Status Resolve(const ChunkServerTarget& target, ChunkServerEndpoint& endpoint, uint64_t timeout = 0) {
    const auto remaining = BlobDeadline::Current().Capped(timeout ? timeout : timeout_us_).Remaining();
    if (!remaining) return {KYTESTORE_DEADLINE_EXCEEDED, "expired before disk lookup"};
    auto r = roots_.Resolve(target.node_id, target.disk_id, endpoint, remaining);
    return {static_cast<kytestore_status_t>(r.code), std::move(r.message),
            static_cast<kytestore_status_t>(r.cause)};
  }
  uint64_t TimeoutUs() const {
    return timeout_us_;
  }
  kyte::control::RetryStats Stats() const {
    return metas_.Stats();
  }
  bool Matches(BlobId id) const {
    auto view = std::atomic_load(&cached_);
    return !view || view->directory.namespace_id == id.high;
  }

 private:
  Status Exchange(Wire::Op, BlobId, kyte::meta::OperationId&, std::string&, std::string&, Lease&,
                  kyte::meta::BlobReadMap* map = nullptr, Lease* retained = nullptr);
  struct Snapshot {
    Lease charge;
    kyte::root::ServiceDirectory directory;
    uint64_t expires_us = 0;
  };
  using SnapshotPtr = std::shared_ptr<const Snapshot>;
  client::Result Refresh(SnapshotPtr&, kyte::control::RetryBudget&, bool forced);
  memory::InstanceBudget& memory_;
  kyte::root::RootServerClient roots_;
  std::string root_seeds_;
  const uint64_t timeout_us_;
  SnapshotPtr cached_;
  kyte::control::ControlEndpointPool metas_;
  const uint64_t refresh_backoff_us_;
  std::mutex refresh_mutex_;
  BlobCondition refreshed_;
  bool refreshing_ = false;
  uint64_t next_refresh_us_ = 0;
  client::Result last_refresh_;
};
}  // namespace kytestore::blob

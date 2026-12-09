#pragma once

#include <array>
#include <cstring>
#include <functional>

#include "client/repair_client.h"

namespace kytestore::tests::repair_fixture {
using namespace kyte::v2::local;
using kytestore::client::ReplicaDescriptor;

class TopologyPeer final : public RepairTopologyClient {
 public:
  RepairTopology topology;               // Authority returned on the next successful lookup.
  std::function<void()> during_resolve;  // May change the authority before producing a lookup response.
  Code failure = Code::kOk;              // Non-OK makes lookup fail before returning a plan.
  Result Resolve(uint64_t, RepairTopology& out, IoDeadline) override {
    if (during_resolve) during_resolve();
    if (failure != Code::kOk) return {failure, "mock topology unavailable"};
    out = topology;
    return {};
  }
};
class ReplicaPeer final : public ReplicaClient {
 public:
  std::array<std::string, 9> data;  // Donor payloads by EC slot. Replicas use slot zero.
  ReplicaDescriptor descriptor;     // Template copied into each pinned reader when it opens.
  size_t opened = 0, closed = 0;    // Reader lifetimes, including failed repair attempts.
  bool fail = false;                // Return an I/O error before copying any donor bytes.
  std::function<Result(const ReplicaLocation&)> on_open;
  std::function<Result(uint16_t, uint16_t, uint64_t)> on_read;
  class View final : public ReplicaReader {
   public:
    View(ReplicaPeer& peer, const ReplicaLocation& location)
        : peer_(peer),
          port_(location.port),
          shard_(location.shard),
          data_(peer.data.at(shard_ == KYTESTORE_NO_EC_SHARD ? 0 : shard_)) {
      ++peer.opened;
    }
    ~View() { ++peer_.closed; }
    Result Read(uint64_t offset, std::span<const iovec> buffers, IoDeadline) override {
      if (peer_.fail) return {Code::kIoError, "source disk EIO"};
      if (peer_.on_read) {
        auto result = peer_.on_read(port_, shard_, offset);
        if (!result.ok()) return result;
      }
      for (const auto& b : buffers) {
        if (offset > data_.size() || b.iov_len > data_.size() - offset) return {Code::kReadPastEnd, {}};
        std::memcpy(b.iov_base, data_.data() + offset, b.iov_len);
        offset += b.iov_len;
      }
      return {};
    }

   private:
    ReplicaPeer& peer_;
    uint16_t port_, shard_;
    const std::string& data_;
  };
  Result Open(const ReplicaLocation& source, std::unique_ptr<ReplicaReader>& out, IoDeadline) override {
    if (on_open) {
      auto result = on_open(source);
      if (!result.ok()) return result;
    }
    out = std::make_unique<View>(*this, source);
    out->descriptor = descriptor;
    out->descriptor.unique_id += source.chunk_id;
    out->descriptor.options.ec_shard_index = source.shard;
    return {};
  }
};
}  // namespace kytestore::tests::repair_fixture

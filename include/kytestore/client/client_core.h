#pragma once

#include "kytestore/client/result.h"
#include "kytestore/client/metrics.h"
#include <cstddef>
#include <memory>
#include <optional>
#include <string_view>

namespace kytestore::client {
// Managed, synchronous direct-endpoint client. Concurrent application threads
// submit to a bounded queue; one native owner schedules bounded Photon RPC channels.
// Mutations serialize per Chunk. Queued contiguous appends may share one RPC.
// Shutdown may overlap calls and drains accepted work. Destruction requires
// callers to have returned and must not race any other member call.
class ClientCore {
 public:
  static Result Open(const ClientOptions& options, std::unique_ptr<ClientCore>& output);
  ~ClientCore();
  ClientCore(const ClientCore&) = delete;
  ClientCore& operator=(const ClientCore&) = delete;
  Result Create(std::uint64_t id,ChunkCreateProfile options = {});
  Result Append(std::uint64_t id, uint64_t unique_id, std::uint64_t expect_offset, std::string_view data);
  Result AppendWithResult(uint64_t id,uint64_t unique_id, uint64_t expect_offset,std::string_view data,kytestore_append_info_t& info);
  Result MarkReadOnly(uint64_t id,uint64_t unique_id,uint64_t observed_eof);
  Result GetInfo(std::uint64_t id, ChunkInfo& info);
  using ReadAllocator=void* (*)(void*,uint64_t);
  Result ReadAllocated(std::uint64_t id,std::uint64_t offset,std::size_t length,ReadAllocator,void* context);
  Result ReadInto(std::uint64_t id, std::uint64_t offset, std::size_t length, void* output);
  Result Read(std::uint64_t id, std::uint64_t offset, std::size_t length, std::string& output);
  Result Trim(std::uint64_t id, std::uint64_t unique_id, std::uint64_t offset, std::uint64_t length);
  Result Seal(uint64_t id,kytestore_seal_info_t& decision);
  Result Delete(std::uint64_t id, std::uint64_t unique_id);
  ClientStats GetStats() const;
  ClientMetricsSnapshot GetMetrics() const;
  void Shutdown();
 private:
  struct Impl;
  explicit ClientCore(const ClientOptions& options);
  std::unique_ptr<Impl> impl_;
};
}  // namespace kytestore::client

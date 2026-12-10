#pragma once

#include "chunkserver/chunk_result.h"
#include "client/chunkserver_client.h"

namespace kyte::v2::local {

// Node-to-node client on the Chunk RPC endpoint. Ordinary IO uses SDK admission.
// Repair control and reads on a pinned sealed source use maintenance admission.
// Owner-vCPU confined, one request per connection. Use a bounded number of
// instances for parallel recovery; never create a connection per retry.
// No automatic retries: a transport failure may follow a committed append.
// kBusy means this request did not execute; caller controls a bounded, jittered
// retry policy and an overall operation deadline.
class InternalChunkClient final {
 public:
  Result Connect(const std::string& host, uint16_t port,
                 uint64_t timeout_us = kytestore::client::ClientOptions::kDefaultTimeoutUs,
                 const kytestore::ChunkServerTarget& target = {}, kytestore::ChunkServerTarget* observed = nullptr) {
    return rpc_.Connect(host, port, timeout_us, target, observed);
  }
  Result Connect(const kytestore::ChunkServerEndpoint& endpoint, kytestore::TransportProtocol transport_protocol,
                 uint64_t timeout, const kytestore::ChunkServerTarget& target,
                 kytestore::ChunkServerTarget* observed = nullptr) {
    return rpc_.Connect(endpoint, transport_protocol, timeout, target, observed);
  }
  Result SetTimeout(uint64_t us) { return rpc_.SetTimeout(us); }
  Result Create(uint64_t id) { return rpc_.Create(id); }
  Result Append(uint64_t id, uint64_t unique_id, uint64_t expect_offset, std::string_view data) {
    return rpc_.Append(id, unique_id, expect_offset, data);
  }
  Result Read(uint64_t id, uint64_t offset, size_t length, std::string& output) {
    return rpc_.Read(id, offset, length, output);
  }
  Result Quarantine(uint64_t id, uint64_t revision, uint64_t observed_journal_sn) {
    return rpc_.Quarantine(id, revision, observed_journal_sn);
  }
  Result ScheduleInstall(uint64_t id) { return rpc_.ScheduleInstall(id); }
  Result InstallReplica(uint64_t id, kytestore::client::ChunkRepairResult& result) {
    return rpc_.Repair({id, kytestore::client::RepairKind::InstallReplica}, result);
  }
  Result GetReplicaInfo(uint64_t id, kytestore::client::ReplicaDescriptor& info) {
    return rpc_.GetReplicaInfo(id, info);
  }
  Result Repair(const kytestore::client::ChunkRepairRequest& request, kytestore::client::ChunkRepairResult& result) {
    return rpc_.Repair(request, result);
  }
  Result OpenReplica(uint64_t id, kytestore::client::ReplicaDescriptor& info) { return rpc_.OpenReplica(id, info); }
  Result ReadIntoV(uint64_t id, uint64_t offset, std::span<const iovec> buffers) {
    return rpc_.ReadIntoV(id, offset, buffers);
  }
  Result Inventory(const kytestore::protocol::InventoryCursor& cursor, uint32_t limit,
                   kytestore::protocol::ChunkInventoryPage& page) {
    return rpc_.Inventory(cursor, limit, page);
  }
  Result GetInfo(uint64_t id, ChunkInfo& info, uint64_t creation_tag = 0) {
    return rpc_.GetInfo(id, info, creation_tag);
  }
  Result Trim(uint64_t id, uint64_t unique_id, uint64_t offset, uint64_t length) {
    return rpc_.Trim(id, unique_id, offset, length);
  }
  Result FreezeChunk(uint64_t id, uint64_t uid, kytestore::ChunkFreezeToken token, ChunkInfo& observation) {
    return rpc_.FreezeChunk(id, uid, token, observation);
  }
  Result Seal(uint64_t id, kytestore_seal_info_t& decision, kytestore::ChunkFreezeToken token = {}) {
    return rpc_.Seal(id, decision, token);
  }
  Result Delete(uint64_t id, uint64_t unique_id) { return rpc_.Delete(id, unique_id); }
  void Close() { rpc_.Close(); }

 private:
  kytestore::client::ChunkServerClient rpc_{RpcRequestSource::Internal};
};

}  // namespace kyte::v2::local

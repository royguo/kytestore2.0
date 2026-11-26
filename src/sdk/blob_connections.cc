#include "blob_connections.h"

#include "blob_control_executor.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <algorithm>
#include <bit>

namespace kytestore::blob {
using kyte::meta::ReadSlice;

struct BlobDiskConnection : ChunkSdk {
  memory::InstanceBudget::Lease charge;    // SDK memory reservation retained with this disk connection.
  kytestore_resolver_config_t resolver{};  // RootServer resolver configuration used on reconnect.
  Status OpenBound(const ChunkSdkOptions& options, kytestore_io_pool* pool) {
    return OpenWith(options, [pool](auto... args) { return kytestore_client_open_pooled(pool, args...); });
  }
  ~BlobDiskConnection() { Close(); }
};
std::shared_ptr<BlobConnections::Entry> BlobConnections::RetireIdle() {
  auto idle = std::find_if(clients_.begin(), clients_.end(), [](const auto& item) {
    return item.second.use_count() == 1 && !item.second->connecting && item.second->client.use_count() == 1;
  });
  if (idle == clients_.end()) return {};
  auto retired = std::move(idle->second);
  clients_.erase(idle);
  return retired;
}

Status BlobConnections::Get(const ChunkServerTarget& target, const ChunkServerEndpoint& hint, BlobId blob,
                            std::shared_ptr<ChunkSdk>& out, bool* dialed) {
  out.reset();
  std::shared_ptr<Entry> entry, retired;
  {
    std::unique_lock lock(mutex_);
    auto it = clients_.find(target.disk_id);
    if (it != clients_.end() && it->second->node_id == target.node_id) {
      entry = it->second;
      if (entry->connecting &&
          !entry->ready.wait_for(lock, std::chrono::microseconds(BlobDeadline::Current().Remaining()),
                                 [&] { return !entry->connecting; }))
        return {KYTESTORE_DEADLINE_EXCEEDED, "waiting for a shared disk connection"};
      out = entry->client;
      return entry->status;
    }
    if (it != clients_.end() && it->second->connecting)
      return {KYTESTORE_CONFLICT, "disk binding changed during connection"};
    if (it != clients_.end()) {
      retired = std::move(it->second);
      clients_.erase(it);
    } else if (clients_.size() >= 256) {
      retired = RetireIdle();
      if (!retired) return {KYTESTORE_BUSY, "active ChunkServer connection limit"};
    }
    memory::InstanceBudget::Lease charge(memory_);
    if (!charge.TryGrow(sizeof(Entry) + target.node_id.size() + target.disk_id.size() + 192))
      return {KYTESTORE_OUT_OF_MEMORY, {}};
    entry = std::make_shared<Entry>(target.node_id, kyte::protocol::ReadSources::Rank(affinity_, target.disk_id),
                                    std::move(charge));
    clients_.emplace(target.disk_id, entry);
  }
  retired.reset();
  Status status;
  try {
    status = Connect(target, hint, blob, out, dialed);
  } catch (const std::bad_alloc&) {
    status.code = KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    status.code = KYTESTORE_INTERNAL;
  }
  {
    std::lock_guard lock(mutex_);
    entry->status = std::move(status);
    entry->client = out;
    entry->connecting = false;
    if (!entry->status.ok()) clients_.erase(target.disk_id);
  }
  entry->ready.notify_all();
  return entry->status;
}

unsigned BlobConnections::Prefer(const ReadSlice& slice, uint64_t candidates) {
  if (std::has_single_bit(candidates)) return std::countr_zero(candidates);
  unsigned winner = 64;
  bool warm = false;
  uint64_t highest = 0;
  std::lock_guard lock(mutex_);
  for (; candidates; candidates &= candidates - 1) {
    const auto slot = std::countr_zero(candidates);
    const auto& target = slice.Source(slot).target;
    const auto it = clients_.find(target.disk_id);
    const bool cached = it != clients_.end() && it->second->node_id == target.node_id;
    if (warm && !cached) continue;
    const auto score = cached ? it->second->rank : kyte::protocol::ReadSources::Rank(affinity_, target.disk_id);
    if (winner == 64 || (cached != warm ? cached : score > highest)) {
      winner = slot;
      warm = cached;
      highest = score;
    }
  }
  return winner;
}

Status BlobConnections::EnsurePool() {
  std::lock_guard lock(pool_mutex_);
  if (pool_) return {};
  auto charge = pool_charge_.Sibling();
  if (!charge.TryGrow(threads_ * (SystemUtil::NativeThreadStackBytes() + 4096)))
    return {KYTESTORE_OUT_OF_MEMORY, "network thread budget exhausted"};
  kytestore_io_pool* pool = nullptr;
  const auto code = kytestore_io_pool_create(threads_, depth_, &pool);
  if (code) return {code, "network thread startup failed"};
  pool_.reset(pool);
  pool_charge_ = std::move(charge);
  return {};
}

Status BlobConnections::Connect(const ChunkServerTarget& target, ChunkServerEndpoint address, BlobId blob,
                                std::shared_ptr<ChunkSdk>& out, bool* dialed) {
  if (!address.port) {
    auto status = BlobControlExecutor::Call([&] { return directory_.Resolve(target, address); });
    if (!status.ok()) return status;
  }
  ChunkSdkOptions opts;
  opts.target = target;
  opts.host = address.ip;
  opts.port = address.port;
  opts.max_connections = lanes_;
  opts.timeout_us = std::min(directory_.TimeoutUs(), ChunkSdkOptions::kMaxTimeoutUs);
  memory::InstanceBudget::Lease charge(memory_);
  auto started = EnsurePool();
  if (!started.ok()) return started;
  const uint64_t required =
      (256U << 10) + uint64_t(lanes_) * KYTESTORE_CHUNK_CLIENT_LANE_STACK_BYTES + KYTESTORE_CLIENT_DISPATCH_STACK_BYTES;
  while (!charge.TryGrow(required)) {
    if (required > memory_.Limit()) return {KYTESTORE_OUT_OF_MEMORY, "disk connection exceeds SDK limit"};
    std::shared_ptr<Entry> idle;
    {
      std::lock_guard lock(mutex_);
      idle = RetireIdle();
    }
    if (!idle) return {KYTESTORE_OUT_OF_MEMORY, "no idle disk connection to reclaim"};
  }
  auto client = std::make_shared<BlobDiskConnection>();
  client->charge = std::move(charge);
  client->resolver = {directory_.RootSeeds(), blob.high};
  opts.resolve_context = &client->resolver;
  opts.resolve_target = kytestore_client_resolve_disk;
  if (dialed) *dialed = true;
  auto status = client->OpenBound(opts, pool_.get());
  if (!status.ok()) return status;
  metrics_.OpenedDisk();
  out = std::move(client);
  return {};
}

Status BlobConnections::Read(BlobId blob, const ReadSlice::Unit& source, uint64_t offset, char* output, size_t length,
                             bool last_resort, bool& skipped, BlobReadSlots* slots) {
  const iovec segment{output, length};
  return Read(blob, source, offset, {&segment, 1}, length, last_resort, skipped, slots);
}
Status BlobConnections::Read(BlobId blob, const ReadSlice::Unit& source, uint64_t offset, std::span<const iovec> output,
                             size_t length, bool last_resort, bool& skipped, BlobReadSlots* slots,
                             bool localize_range_fault) {
  skipped = false;
  if (!source.uid) return {KYTESTORE_CONFLICT, "unbound Blob read source"};
  BlobReadSlots::Permit permit(slots);
  if (permit.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "read window deadline", KYTESTORE_BUSY};
  BlobDeadline attempt(BlobDeadline::Current().Capped(timeout_us_));
  if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
  auto probe = health_.Begin(source, offset, length, last_resort);
  if (probe.skip) {
    skipped = true;
    metrics_.CooldownSkip();
    return {probe.skip, "read source is cooling"};
  }
  if (probe.id) metrics_.Probe();
  try {
    std::shared_ptr<ChunkSdk> disk;
    bool dialed = false;
    auto status = Get(source.target, source.endpoint, blob, disk, &dialed);
    if (status.ok()) {
      if (output.size() == 1) {
        uint64_t got = 0;
        status = disk->ReadUnitInto(source.id, source.uid, offset, output.front().iov_base, length, got);
        if (status.ok() && got != length) status = {KYTESTORE_READ_PAST_END, "short unit read inside adopted range"};
      } else {
        status = disk->ReadUnitIntoV(source.id, source.uid, offset, output.data(), output.size());
      }
    }
    // A disconnected read can be replayed safely. Local queue deadlines and
    // a failed RS lookup do not provide disk-health evidence.
    if (status.code == KYTESTORE_OUTCOME_UNKNOWN) {
      const auto cause = status.cause_code;
      status.code = cause == KYTESTORE_IO_ERROR || cause == KYTESTORE_CLOSED || cause == KYTESTORE_OK ||
                            cause == KYTESTORE_OUTCOME_UNKNOWN
                        ? KYTESTORE_UNAVAILABLE
                        : cause;
    }
    // A scatter read can fail on just one constituent page. Its narrower retries record the affected interval.
    using Sources = kyte::protocol::ReadSources;
    const bool ambiguous = localize_range_fault && Sources::SourceFailure(status.code) &&
                           Sources::Scope(status.code) == Sources::FaultScope::Range;
    health_.Finish(probe, source, offset, length, (disk || dialed) && !ambiguous ? status.code : KYTESTORE_BUSY);
    return status;
  } catch (...) {
    health_.Finish(probe, source, offset, length, KYTESTORE_INTERNAL);
    throw;
  }
}

}  // namespace kytestore::blob
#endif

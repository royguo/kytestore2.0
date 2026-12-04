#include "blob_directory.h"

#include <unistd.h>

#include <chrono>

#include "blob_control_executor.h"
#include "kyte/protocol/control_socket.h"
#include "kyte/protocol/native_control.h"
#include "kytestore/system_util.h"

namespace kytestore::blob {
using client::Code;
using client::Result;
using CatalogWire = kyte::protocol::MetaCatalogWire;
namespace control = kyte::control;

Result BlobDirectory::Refresh(SnapshotPtr& view, control::RetryBudget& budget, bool forced) {
  std::unique_lock lock(refresh_mutex_);
  if (refreshing_) {
    if (!refreshed_.wait_for(lock, std::chrono::microseconds(budget.deadline.Remaining()),
                             [&] { return !refreshing_; }))
      return {Code::kDeadlineExceeded, "deadline waiting for MS discovery"};
    view = std::atomic_load(&cached_);
    return last_refresh_;
  }
  const auto current = std::atomic_load(&cached_);
  if (view != current) {
    view = current;
    return {};
  }
  if (SystemUtil::MonotonicMicros() < next_refresh_us_) return last_refresh_;
  auto fresh = std::make_shared<Snapshot>();
  refreshing_ = true;
  lock.unlock();
  Result result;
  try {
    fresh->charge = Lease(memory_);
    result = roots_.Discover(fresh->directory, budget);
    if (result.ok()) {
      for (const auto& endpoint : fresh->directory.metaservers)
        fresh->charge.Grow(3 * (sizeof(endpoint) + endpoint.ip.capacity() + 64));
      fresh->expires_us = SystemUtil::MonotonicMicros() + kyte::root::LeasePolicy::kDefaultIntervalSeconds * 1000000;
      metas_.ReplaceEndpoints(fresh->directory.metaservers);
    }
  } catch (const std::bad_alloc&) {
    result.code = Code::kOutOfMemory;
  } catch (...) {
    // Wake every caller waiting on this refresh even when an adapter throws.
    result.code = Code::kInternal;
  }
  lock.lock();
  if (result.ok()) {
    view = std::move(fresh);
    std::atomic_store(&cached_, view);
  }
  if (forced || !result.ok() || view->directory.metaservers.empty())
    next_refresh_us_ = SystemUtil::MonotonicMicros() + refresh_backoff_us_;
  refreshing_ = false;
  last_refresh_ = std::move(result);
  refreshed_.notify_all();
  return last_refresh_;
}

Result BlobDirectory::Catalog(CatalogWire::Op op, BlobCreateOptions blob, BlobId& id) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (kytestore_io_current()) return BlobControlExecutor::Call([&] { return Catalog(op, blob, id); });
#endif
  auto budget = metas_.Budget(BlobDeadline::Current().Capped(timeout_us_).Remaining());
  CatalogWire::Request req;
  req.op = op;
  req.blob = blob;
  const bool mutation = op == CatalogWire::Op::Create;
  if (mutation) {
    std::array<uint64_t, 2> token{};
    if (::getentropy(token.data(), sizeof(token)) || (!token[0] && !token[1]))
      return {Code::kIoError, "cannot generate metadata operation ID"};
    req.operation_high = token[0];
    req.operation_low = token[1];
  }
  auto view = std::atomic_load(&cached_);
  if (!view || view->directory.metaservers.empty() || view->expires_us <= SystemUtil::MonotonicMicros()) {
    auto status = Refresh(view, budget, false);
    if (!status.ok()) return status;
    if (view->directory.metaservers.empty()) return {Code::kUnavailable, "no live MetaServer"};
  }
  req.namespace_id = view->directory.namespace_id;
  BlobId accepted{};
  auto result = metas_.Call(
      budget, mutation ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
      [&](const ChunkServerEndpoint& endpoint, const control::Deadline& limit) -> control::AttemptResult {
        auto deadline = limit.Capped(kyte::root::LeasePolicy::kRpcTimeoutUs);
        req.timeout_us = deadline.Remaining();
        if (!req.timeout_us)
          return {{Code::kDeadlineExceeded, "metadata attempt expired"}, control::AttemptSource::Local};
        CatalogWire::Frame frame;
        CatalogWire::NameBuffer name;
        auto status = CatalogWire::Encode(req, frame, name);
        if (!status.ok()) return {std::move(status), control::AttemptSource::Local};
        bool submitted = false;
        CatalogWire::Reply reply;
        status = kyte::protocol::NativeControl::Send(endpoint, frame, deadline, submitted, [&](int fd) {
          if (!kyte::protocol::ControlSocket::Transfer(fd, CatalogWire::NameBody(frame, name), true, deadline) ||
              !kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline))
            return Result{Code::kUnavailable, "incomplete metadata reply"};
          return CatalogWire::Decode(frame, reply);
        });
        if (!status.ok()) return control::AttemptResult::Transport(std::move(status), submitted);
        if (reply.namespace_id != req.namespace_id && (reply.namespace_id || reply.status.code != Code::kUnavailable)) {
          if (reply.status.code == Code::kNamespaceMismatch) return {std::move(reply.status)};
          return control::AttemptResult::Transport({Code::kNamespaceMismatch, "foreign metadata reply"}, submitted);
        }
        if (reply.status.ok()) accepted = reply.id;
        return {std::move(reply.status)};
      },
      nullptr, [&](control::RetryBudget& remaining) { return Refresh(view, remaining, true); });
  if (result.ok()) id = accepted;
  return result;
}

Status BlobDirectory::OpenRead(BlobId id, kyte::meta::BlobReadMap& map, Lease& retained) {
  Lease encoded(memory_);
  kyte::meta::RowWriter input;
  input(id);
  kyte::meta::OperationId request{};
  std::string output;
  return Exchange(Wire::Op::OpenRead, id, request, input.data, output, encoded, &map, &retained);
}
Status BlobDirectory::RefreshReadMap(const kyte::meta::ReadMapStamp& cached, kyte::meta::BlobReadMap& map,
                                     Lease& retained, bool& unchanged) {
  Lease encoded(memory_);
  kyte::meta::RowWriter input;
  input(cached);
  kyte::meta::OperationId request{};
  std::string output;
  unchanged = false;
  return Exchange(Wire::Op::RefreshReadMap, cached.blob, request, input.data, output, encoded, &map, &retained,
                  &unchanged);
}
Status BlobDirectory::Exchange(Wire::Op op, BlobId blob, kyte::meta::OperationId& id, std::string& input,
                               std::string& output, Lease& encoded, kyte::meta::BlobReadMap* map, Lease* retained,
                               bool* unchanged) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (kytestore_io_current())
    return BlobControlExecutor::Call(
        [&] { return Exchange(op, blob, id, input, output, encoded, map, retained, unchanged); });
#endif
  auto budget = metas_.Budget(BlobDeadline::Current().Capped(timeout_us_).Remaining());
  auto view = std::atomic_load(&cached_);
  auto status = [&]() -> Result {
    if (!view || view->directory.metaservers.empty() || view->expires_us <= SystemUtil::MonotonicMicros()) {
      auto found = Refresh(view, budget, false);
      if (!found.ok()) return found;
    }
    const auto scope = view->directory.namespace_id;
    if (op != Wire::Op::ListBlobs && blob.high != scope) return {Code::kNamespaceMismatch, "foreign blob ID"};
    Wire::Header h{op, scope};
    const bool mutation = Wire::Mutation(op);
    if (mutation && !id.high && !id.low && (::getentropy(&id, sizeof(id)) || (!id.high && !id.low)))
      return {Code::kIoError, "cannot allocate metadata operation ID"};
    h.id = id;
    return metas_.Call(
        budget, mutation ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
        [&](const ChunkServerEndpoint& endpoint, const control::Deadline& limit) -> control::AttemptResult {
          auto deadline = map ? limit : limit.Capped(kyte::root::LeasePolicy::kRpcTimeoutUs);
          h.timeout_us = deadline.Remaining();
          if (!h.timeout_us)
            return {{Code::kDeadlineExceeded, "metadata attempt expired"}, control::AttemptSource::Local};
          kyte::protocol::ControlFrame::Frame frame;
          Wire::Encode(h, input, frame);
          bool submitted = false;
          Result business;
          auto transport =
              kyte::protocol::NativeControl::Send(endpoint, frame, deadline, submitted, [&](int fd) -> Result {
                Wire::Header reply;
                std::string data;
                if (!kyte::protocol::ControlSocket::Transfer(fd, input, true, deadline) ||
                    !kyte::protocol::ControlSocket::Transfer(fd, frame, false, deadline) ||
                    !Wire::Decode(frame, reply) || reply.op != op || reply.scope != scope || reply.id != h.id)
                  return {Code::kUnavailable, "incomplete metadata response"};
                try {
                  Lease frame_charge(memory_);
                  frame_charge.Grow(uint64_t(reply.size) + 32);
                  if (!Wire::Receive(fd, reply, data, deadline))
                    return {Code::kUnavailable, "incomplete metadata response"};
                  kyte::meta::RowReader reader(data);
                  Status result;
                  uint32_t hint;
                  reader(result, hint);
                  if (!client::IsValidCode(result.code) || !client::IsValidCode(result.cause_code) ||
                      !control::ReplyHint::Decode(hint, business.control_hint))
                    return {Code::kProtocolError, "invalid metadata status"};
                  business.code = static_cast<Code>(result.code);
                  business.cause = static_cast<Code>(result.cause_code);
                  business.message = std::move(result.message);
                  if (business.ok() && map) {
                    if (unchanged) {
                      bool matched = false;
                      reader(matched);
                      if (matched) {
                        if (reader.bytes != input)
                          return {Code::kProtocolError, "incorrect cached read map confirmation"};
                        *unchanged = true;
                        return {};
                      }
                    }
                    return Wire::ReceiveReadMap(fd, h, reader, blob, *map, deadline, retained);
                  }
                  if (business.ok()) {
                    encoded.Grow(reader.bytes.size() + 32);
                    output.assign(reader.bytes);
                  }
                } catch (const std::bad_alloc&) {
                  business.code = mutation ? Code::kOutcomeUnknown : Code::kOutOfMemory;
                  if (mutation) business.cause = Code::kOutOfMemory;
                  return {};
                } catch (const kyte::meta::StoreFailure&) {
                  return {Code::kProtocolError, "invalid metadata response"};
                }
                return {};
              });
          if (!transport.ok()) return control::AttemptResult::Transport(std::move(transport), submitted);
          return {std::move(business)};
        },
        nullptr, [&](control::RetryBudget& remaining) { return Refresh(view, remaining, true); });
  }();
  return {static_cast<kytestore_status_t>(status.code), std::move(status.message),
          static_cast<kytestore_status_t>(status.cause)};
}
}  // namespace kytestore::blob

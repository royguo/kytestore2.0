#pragma once

#include "kyte/io_deadline.h"
#include "kyte/protocol/root_rpc.h"
#include "kyte/root/client.h"

namespace kyte::root {
struct RootCall {
  const RootWire::Request& request;        // Membership request being sent.
  const RootWire::Frame& frame;            // Encoded frame borrowed for the exchange.
  v2::local::IoDeadline deadline;          // Absolute attempt deadline.
  RootWire::Reply reply{};                 // Decoded membership reply.
  std::vector<LiveDisk> disks;             // Disks returned by a directory query.
  std::vector<ChunkServerEndpoint> metas;  // MetaServer addresses returned by discovery.
  bool submitted = false;                  // Request has crossed the submission boundary.

  template <class Reader>
  Result Receive(Reader read) {
    RootWire::Frame data;
    if (!read(data)) return {Code::kUnavailable, "incomplete RootServer reply"};
    auto result = RootWire::Decode(data, reply);
    if (!result.ok()) return result;
    if (reply.heartbeat.status.code == Code::kNamespaceMismatch) return {};
    if (request.namespace_id && reply.namespace_id != request.namespace_id &&
        (reply.namespace_id || reply.heartbeat.status.code != Code::kUnavailable ||
         reply.heartbeat.status.control_hint.scope != control::FailureScope::Endpoint))
      return {Code::kNamespaceMismatch, "foreign RootServer reply"};
    if (!reply.heartbeat.status.ok()) return {};
    if (reply.count && ((request.op != RootWire::Request::List && request.op != RootWire::Request::Discover) ||
                        reply.count > request.page.limit))
      return {Code::kProtocolError, "unexpected directory record count"};
    if (request.op == RootWire::Request::Resolve &&
        (!MembershipPolicy::ValidEndpoint(reply.endpoint) || !reply.heartbeat.session))
      return {Code::kProtocolError, "invalid RootServer route"};
    if (request.op == RootWire::Request::Report &&
        (!reply.heartbeat.session || (request.session && request.session != reply.heartbeat.session) ||
         reply.heartbeat.remaining_lease_us > LeasePolicy::LeaseMicros(request.report.interval_seconds)))
      return {Code::kProtocolError, "invalid RootServer lease"};
    if (request.op == RootWire::Request::Discover) {
      metas.reserve(reply.count);
      for (size_t i = 0; i < reply.count; ++i) {
        if (!read(data)) return {Code::kUnavailable, "incomplete MetaServer directory"};
        ChunkServerEndpoint endpoint;
        result = RootWire::Decode(data, endpoint);
        if (!result.ok()) return result;
        const auto& last = metas.empty() ? request.after : metas.back();
        if (endpoint.ip < last.ip || (endpoint.ip == last.ip && endpoint.port <= last.port))
          return {Code::kProtocolError, "unordered MetaServer directory"};
        metas.push_back(std::move(endpoint));
      }
      return {};
    }
    if (!reply.count) return {};
    std::vector<RootWire::Frame> frames(reply.count);
    auto bytes = RootWire::PageBytes(frames);
    if (!read(bytes)) return {Code::kUnavailable, "incomplete RootServer disk page"};
    disks.reserve(reply.count);
    for (const auto& record : frames) {
      LiveDisk disk;
      result = RootWire::Decode(record, disk);
      if (!result.ok()) return result;
      if ((request.page.view == DiskPage::View::Restricted && disk.access == DiskAccess::Active) ||
          (!disk.session && request.page.view != DiskPage::View::Restricted &&
           (request.page.view == DiskPage::View::Live || disk.access != DiskAccess::Offline)))
        return {Code::kProtocolError, "disk record is outside the requested directory view"};
      if (disk.disk_id <= (disks.empty() ? request.page.after_disk_id : disks.back().disk_id))
        return {Code::kProtocolError, "unordered RootServer disk page"};
      disks.push_back(std::move(disk));
    }
    return {};
  }
};
}  // namespace kyte::root

#include <functional>

#include "root_call.h"

namespace kyte::root {
struct RootServerClient::Exchange {
  RootWire::Request request{};             // Request arguments held across retries.
  RootWire::Reply reply{};                 // Decoded result of the exchange.
  std::vector<LiveDisk> disks;             // Storage routes returned for a disk page.
  std::vector<ChunkServerEndpoint> metas;  // Service endpoints returned for discovery.
};
RootServerClient::RootServerClient(std::vector<ChunkServerEndpoint> endpoints, RootTransport transport,
                                   control::RetryOptions options)
    : peers_(control::Service::Root, options),
      transport_(transport),
      configuration_(transport ? MembershipPolicy::ValidateEndpoints(endpoints)
                               : Result{Code::kInvalidArgument, "missing RootServer transport"}) {
  peers_.ReplaceEndpoints(endpoints);
}

void RootServerClient::Run(Exchange& op, control::RetryBudget& budget) const {
  RootWire::Frame frame;
  if (!configuration_.ok()) {
    op.reply.heartbeat.status = configuration_;
    return;
  }
  if (!namespace_id_.load() && op.request.op != RootWire::Request::Discover) {
    Exchange identity;
    identity.request.op = RootWire::Request::Discover;
    identity.request.page.limit = 0;
    Run(identity, budget);
    if (!identity.reply.heartbeat.status.ok()) {
      op.reply.heartbeat.status = std::move(identity.reply.heartbeat.status);
      return;
    }
  }
  op.request.namespace_id = namespace_id_.load();
  auto encoded = RootWire::Encode(op.request, frame);
  if (!encoded.ok()) {
    op.reply.heartbeat.status = std::move(encoded);
    return;
  }
  const bool registration = op.request.op == RootWire::Request::Report && !op.request.session;
  const bool write = op.request.op == RootWire::Request::Report || op.request.op == RootWire::Request::PublishMeta ||
                     (op.request.op == RootWire::Request::Policy && op.request.disk_policy.desired);
  control::EndpointPreference preference;
  if (registration) {
    preference.affinity = std::hash<std::string>{}(op.request.report.attempt_id);
    preference.observer = op.request.report.observer;
  }
  auto result = peers_.Call(
      budget, write ? control::Replay::IdempotentMutation : control::Replay::ReadOnly,
      [&](const ChunkServerEndpoint& endpoint, const control::Deadline& deadline) -> control::AttemptResult {
        RootCall call{op.request, frame, deadline};
        auto sent = transport_(endpoint, call);
        if (!sent.ok()) return control::AttemptResult::Transport(std::move(sent), call.submitted);
        auto& h = call.reply.heartbeat;
        if (h.status.ok() && !op.request.namespace_id) {
          uint64_t pinned = 0;
          if (!namespace_id_.compare_exchange_strong(pinned, call.reply.namespace_id) &&
              pinned != call.reply.namespace_id)
            return {{Code::kNamespaceMismatch, "discovery raced with a different namespace"}};
        }
        if (registration && h.status.code == Code::kBusy && h.retry_after_us) h.observer = endpoint;
        auto status = std::move(h.status);
        op.reply = std::move(call.reply);
        op.metas = std::move(call.metas);
        op.disks = std::move(call.disks);
        return {std::move(status)};
      },
      registration ? &preference : nullptr);
  if (!result.ok()) {
    op.reply.heartbeat.session = op.reply.heartbeat.remaining_lease_us = 0;
    if (result.code != Code::kBusy) {
      op.reply.heartbeat.retry_after_us = 0;
      op.reply.heartbeat.observer.reset();
    }
  }
  op.reply.heartbeat.status = std::move(result);
}
Result RootServerClient::Discover(ServiceDirectory& out, uint64_t timeout_us) const {
  auto budget = peers_.Budget(timeout_us);
  return Discover(out, budget);
}
Result RootServerClient::Discover(ServiceDirectory& out, control::RetryBudget& parent) const {
  auto budget = parent;
  budget.deadline = parent.deadline.Capped(LeasePolicy::kRpcTimeoutUs);
  ServiceDirectory view;
  Exchange page;
  page.request.op = RootWire::Request::Discover;
  for (;;) {
    Run(page, budget);
    parent.extra_attempts_left = budget.extra_attempts_left;
    if (!page.reply.heartbeat.status.ok()) return std::move(page.reply.heartbeat.status);
    view.namespace_id = page.reply.namespace_id;
    for (auto& endpoint : page.metas) view.metaservers.push_back(std::move(endpoint));
    if (page.metas.size() < page.request.page.limit) break;
    page.request.after = view.metaservers.back();
  }
  out = std::move(view);
  return {};
}
Result RootServerClient::PublishMeta(const ControlServiceReport& report) {
  Exchange op;
  op.request.op = RootWire::Request::PublishMeta;
  op.request.meta = report;
  auto budget = peers_.Budget(LeasePolicy::kRpcTimeoutUs);
  Run(op, budget);
  return std::move(op.reply.heartbeat.status);
}
RootHeartbeatReply RootServerClient::Report(const ChunkServerReport& r, uint64_t session) {
  Exchange op{{RootWire::Request::Report, r, session}};
  auto budget = peers_.Budget(LeasePolicy::kRpcTimeoutUs);
  Run(op, budget);
  return std::move(op.reply.heartbeat);
}
Result RootServerClient::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                                 uint64_t timeout_us, uint64_t* session) const {
  Exchange op;
  op.request.op = RootWire::Request::Resolve;
  op.request.report.node_id = node;
  op.request.report.disk_ids[0] = disk;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  if (op.reply.heartbeat.status.ok()) {
    endpoint = std::move(op.reply.endpoint);
    if (session) *session = op.reply.heartbeat.session;
  }
  return std::move(op.reply.heartbeat.status);
}
RootHeartbeatReply RootServerClient::ManageDisk(const DiskPolicyRequest& request, uint64_t timeout_us) {
  Exchange op;
  op.request.op = RootWire::Request::Policy;
  op.request.disk_policy = request;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  return std::move(op.reply.heartbeat);
}
Result RootServerClient::ListDisks(const DiskPage& page, std::vector<LiveDisk>& disks, uint64_t timeout_us) const {
  Exchange op;
  op.request.op = RootWire::Request::List;
  op.request.page = page;
  auto budget = peers_.Budget(std::min(timeout_us, LeasePolicy::kRpcTimeoutUs));
  Run(op, budget);
  if (op.reply.heartbeat.status.ok()) disks = std::move(op.disks);
  return std::move(op.reply.heartbeat.status);
}
}  // namespace kyte::root

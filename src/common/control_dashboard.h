#pragma once
#include "common/dashboard.h"
#include "metastore/pool_stats.h"
#include "protocol/control_listener.h"
#include "protocol/openmetrics_counters.h"
namespace kyte::dashboard {
class ControlQueues {
 public:
  static void Listener(const protocol::ListenerStats& q, Sample& s, protocol::OpenMetricsCounters& out,
                       std::string prefix) {
    s.queues[0] = {"Busy RPC workers", "Control RPC listener threads", q.busy, q.workers};
    if (q.pending) s.queues[1] = {"Accept backlog", "Linux TCP listen socket", *q.pending, q.backlog};
    out.Gauge(prefix + "_rpc_workers_busy", q.busy);
    out.Gauge(prefix + "_rpc_workers", q.workers);
    if (q.pending) out.Gauge(prefix + "_rpc_accept_backlog", *q.pending);
    if (q.backlog) out.Gauge(prefix + "_rpc_accept_backlog_limit", *q.backlog);
    const auto name = prefix + "_rpc_connections_accepted";
    out.Family(name);
    out.Sample(q.accepted);
  }
  static void Pool(Sample& s, size_t index, const metastore::PoolStats& p, const char* active, const char* waiting,
                   const char* source) {
    s.queues[index] = {active, source, p.active, p.capacity};
    s.queues[index + 1] = {waiting, source, p.waiting, {}, p.peak_waiting};
  }
};
}  // namespace kyte::dashboard

#include "kyte/root_client.h"
#include "kyte/io_deadline.h"
#include <arpa/inet.h>
#include <photon/net/socket.h>
#include <photon/net/utils.h>

namespace kyte::v2::local {
root::RootWire::Reply NetworkRootServerClient::Exchange(const root::RootWire::Request& request,uint64_t timeout_us) const {
  root::RootWire::Reply reply{};
  root::RootWire::Frame frame;
  reply.heartbeat.status=root::RootWire::Encode(request,frame);
  if (!reply.heartbeat.status.ok()) return reply;
  IoDeadline total(std::min(timeout_us,kTimeoutUs));
  const auto first=preferred_;
  bool submitted=false;
  std::optional<root::RootWire::Reply> backend_failure;
  for (size_t i=0; i<endpoints_.size() && !total.Expired(); ++i) {
    const size_t index=(first+i)%endpoints_.size();
    const auto& target=endpoints_[index];
    IoDeadline attempt=total.Capped(total.Remaining()/(endpoints_.size()-i));
    if (attempt.Expired()) continue;
    in_addr ipv4{};
    photon::net::IPAddr ip;
    if (inet_pton(AF_INET,target.ip.c_str(),&ipv4)==1) ip=photon::net::IPAddr(ipv4.s_addr);
    else {
      std::unique_ptr<photon::net::Resolver> dns(photon::net::new_default_resolver(0,attempt.Remaining()));
      if (!dns || (ip=dns->resolve(target.ip)).undefined()) continue;
    }
    std::unique_ptr<photon::net::ISocketClient> dialer(photon::net::new_tcp_socket_client());
    if (!dialer || attempt.Expired()) continue;
    dialer->timeout(attempt.Remaining());
    std::unique_ptr<photon::net::ISocketStream> conn(dialer->connect(photon::net::EndPoint(ip,target.port)));
    if (!conn || attempt.Expired()) continue;
    conn->timeout(attempt.Remaining());
    submitted=true;
    if (conn->write(frame.data(),frame.size())!=ssize_t(frame.size()) || attempt.Expired()) continue;
    root::RootWire::Frame response;
    conn->timeout(attempt.Remaining());
    if (conn->read(response.data(),response.size())!=ssize_t(response.size())) continue;
    auto status=root::RootWire::Decode(response,reply);
    if (!status.ok()) continue;
    // A disconnected database client or a saturated worker pool can be local to one RS.
    if (reply.heartbeat.status.code==Code::kUnavailable ||
        (reply.heartbeat.status.code==Code::kBusy && !reply.heartbeat.retry_after_us) ||
        reply.heartbeat.status.code==Code::kOutcomeUnknown) {
      backend_failure=std::move(reply);
      continue;
    }
    // Keep a contender on the RS observing its incumbent's monotonic lease.
    preferred_=index;
    return reply;
  }
  if (backend_failure) return std::move(*backend_failure);
  if (submitted && request.op==root::RootWire::Request::Report)
    reply.heartbeat.status={Code::kOutcomeUnknown,"no confirmed RootServer reply"};
  else reply.heartbeat.status={total.Expired()?Code::kDeadlineExceeded:Code::kUnavailable,"no reachable RootServer"};
  return reply;
}
RootHeartbeatReply NetworkRootServerClient::Report(const ChunkServerReport& r,uint64_t session) {
  return Exchange({root::RootWire::Request::Report,r,session},kTimeoutUs).heartbeat;
}
Result NetworkRootServerClient::Resolve(std::string_view node,std::string_view disk,ChunkServerEndpoint& endpoint,uint64_t timeout_us) const {
  root::RootWire::Request request{};
  request.op=root::RootWire::Request::Resolve;
  request.report.node_id=node;
  request.report.disk_ids[0]=disk;
  auto reply=Exchange(request,timeout_us);
  if (reply.heartbeat.status.ok()) {
    in_addr ip{};
    if (!reply.endpoint.port || inet_pton(AF_INET,reply.endpoint.ip.c_str(),&ip)!=1 || ip.s_addr==INADDR_ANY)
      return {Code::kProtocolError,"invalid RootServer route"};
    endpoint=std::move(reply.endpoint);
  }
  return reply.heartbeat.status;
}
}  // namespace kyte::v2::local

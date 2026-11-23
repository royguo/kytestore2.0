#include "kyte/chunkserver_membership.h"
#include "kyte/store_identity.h"
#include "kytestore/log.h"
#include <algorithm>
#include <cstdio>

namespace kyte::v2::local {
kytestore_status_t RootServerClient::ResolveTarget(void* context,const char* node,const char* disk,uint64_t timeout_us,
                                                  kytestore_target_endpoint_t* endpoint,kytestore_error_t* error) {
  if(!context || !node || !disk || !endpoint) return KYTESTORE_INVALID_ARGUMENT;
  if(!timeout_us) return KYTESTORE_DEADLINE_EXCEEDED;
  ChunkServerEndpoint address;
  auto result=static_cast<RootServerClient*>(context)->Resolve(node,disk,address,timeout_us);
  if(!result.ok()) {
    if(error) std::snprintf(error->message,sizeof(error->message),"%s",result.message.c_str());
    return static_cast<kytestore_status_t>(result.code);
  }
  if(address.ip.size()>=sizeof(endpoint->ip)) return KYTESTORE_INVALID_ARGUMENT;
  std::snprintf(endpoint->ip,sizeof(endpoint->ip),"%s",address.ip.c_str());
  endpoint->port=address.port;
  return KYTESTORE_OK;
}
RootHeartbeatReply MockRootServerClient::Report(const ChunkServerReport& report,uint64_t session) {
  const auto& disk=report.disk_ids.front();
  if (auto valid = root::MembershipPolicy::Validate(report); !valid.ok()) return {valid};
  const auto now=clock_();
  auto found=disks_.find(disk);
  if(found!=disks_.end() && found->second.node!=report.node_id)
    return {{Code::kConflict,"disk registered with another node"}};
  if (!session && !report.attempt_id.empty()) {
    auto it = receipts_.find(report.attempt_id);
    if (it != receipts_.end()) {
      if (it->second.disk != disk) return {{Code::kConflict, "registration attempt belongs to another disk"}};
      session = it->second.session;
    }
  }
  if (session) {
    if (found == disks_.end()) return {{Code::kNotFound, "no registration for this disk"}};
    auto check = root::MembershipPolicy::CheckSession(session, found->second.session, found->second.endpoint == report.endpoint);
    if (check.ok()) check = root::MembershipPolicy::CheckHeartbeat(report, found->second.heartbeat_sn, found->second.period);
    if (!check.ok()) return {check};
    if (now > found->second.expires_us) return {{Code::kNotFound, "membership session expired"}};
  }
  if(!session) {
    uint64_t wait_us=0;
    const ChunkServerEndpoint* incumbent=nullptr;
    Registration* reused_endpoint=nullptr;
    for(auto& [id,record]:disks_) {
      if(!record.session) continue;
      if(id!=disk && record.endpoint==report.endpoint) reused_endpoint=&record;
      if(record.node!=report.node_id || now>record.expires_us) continue;
      if(root::MembershipPolicy::Conflicts(report,id,record.endpoint) &&
         record.expires_us-now+1>wait_us) {
        wait_us=record.expires_us-now+1;
        incumbent=&record.endpoint;
      }
    }
    if(incumbent) return {{Code::kBusy,"previous endpoint "+incumbent->ip+":"+std::to_string(incumbent->port)+" is alive"},0,wait_us};
    // Re-registering the same address is immediate and fences any earlier incarnation.
    if(generation_==UINT64_MAX) return {{Code::kOutOfRange,"membership session exhausted"}};
    session=++generation_;
    if (!report.attempt_id.empty()) receipts_.emplace(report.attempt_id, Receipt{disk, session});
    found=disks_.insert_or_assign(disk,Registration{report.node_id,report.endpoint,session}).first;
    // One data listener serves one disk. Publish the new owner before retiring the old route.
    if(reused_endpoint) reused_endpoint->session=0;
  }
  found->second.heartbeat_sn=report.heartbeat_sn;
  found->second.period=report.interval_seconds;
  found->second.expires_us=now+MembershipOptions::LeaseMicros(report.interval_seconds);
  return {{},session,0};
}
Result MockRootServerClient::Resolve(std::string_view node,std::string_view disk,ChunkServerEndpoint& endpoint,uint64_t timeout_us) const {
  if(!timeout_us) return {Code::kDeadlineExceeded,{}};
  auto it=disks_.find(disk);
  if(it==disks_.end() || it->second.node!=node) return {Code::kNotFound,"unknown disk on node"};
  if(!it->second.session || clock_()>it->second.expires_us) return {Code::kUnavailable,"disk has no live endpoint"};
  endpoint=it->second.endpoint;
  return {};
}
bool MockRootServerClient::NodeAlive(std::string_view node) const {
  const auto now=clock_();
  for(const auto& [disk,record]:disks_)
    if(record.session && record.node==node && now<=record.expires_us) return true;
  return false;
}
std::vector<std::string> MockRootServerClient::LiveDisks(std::string_view node) const {
  const auto now=clock_();
  std::vector<std::string> ids;
  for(const auto& [disk,record]:disks_) if(record.session && record.node==node && now<=record.expires_us) ids.push_back(disk);
  return ids;
}
Result MockMetaServerClient::Heartbeat(std::string_view node,std::string_view disk,uint64_t session) {
  last_node=node; last_disk=disk; last_session=session; ++reports;
  return {};
}
Result ChunkServerMembership::RootHeartbeat() {
  const auto start=kytestore::SystemUtil::MonotonicMicros();
  // Keep the period sent in this call stable across a yielding client.
  if (report_.attempt_id.empty()) {
    auto result = StoreIdentity::RandomId(report_.attempt_id);
    if (!result.ok()) return result;
  }
  if (last_heartbeat_sn_ == UINT64_MAX) return {Code::kOutOfRange, "heartbeat sequence exhausted"};
  report_.heartbeat_sn = ++last_heartbeat_sn_;
  ChunkServerReport sent=report_;
  auto session=session_;
  const auto proposed_expiry=start+MembershipOptions::LeaseMicros(sent.interval_seconds);
  // Root may apply a shorter lease even when its reply is lost.
  if(session) expires_us_=std::min(expires_us_,proposed_expiry);
  auto reply=clients_.root.Report(sent,session);
  if(reply.status.code==Code::kNotFound) {
    // Root explicitly allows re-registration after expiry. A superseded holder
    // keeps presenting its old token and cannot evict the current listener.
    session=session_=expires_us_=0;
    auto result = StoreIdentity::RandomId(report_.attempt_id);
    if (!result.ok()) return result;
    sent.attempt_id = report_.attempt_id;
    reply=clients_.root.Report(sent,0);
  }
  next_root_us_=report_.interval_seconds*1000000;
  if(!reply.status.ok() || !reply.session || (session && reply.session!=session)) {
    if(reply.status.ok()) reply.status={Code::kProtocolError,"invalid root membership session"};
    if(reply.status.code==Code::kConflict || reply.status.code==Code::kBusy || reply.status.code==Code::kProtocolError)
      expires_us_=0;
    // A lost response to an interval increase must not delay retry past the old lease.
    if(confirmed_interval_us_) next_root_us_=std::min(next_root_us_,confirmed_interval_us_/2);
    if(reply.retry_after_us) next_root_us_=std::min(next_root_us_,reply.retry_after_us);
    LOG_EVERY_N_SECONDS(WARNING,5,"root_heartbeat node=%s disk=%s ip=%s port=%u code=%s retry_after_us=%llu detail=%s",
        sent.node_id.c_str(),sent.disk_ids.front().c_str(),sent.endpoint.ip.c_str(),unsigned(sent.endpoint.port),
        kytestore::client::CodeName(reply.status.code),(unsigned long long)reply.retry_after_us,reply.status.message.c_str());
    return reply.status;
  }
  if(session_!=reply.session)
    LOG(INFO,"registered node=%s disk=%s ip=%s port=%u membership_session=%llu",
        sent.node_id.c_str(),sent.disk_ids.front().c_str(),sent.endpoint.ip.c_str(),unsigned(sent.endpoint.port),
        (unsigned long long)reply.session);
  session_=reply.session;
  confirmed_interval_us_=sent.interval_seconds*1000000;
  // The client's lease starts at send time. Only the RootServer compares arrival times.
  expires_us_=proposed_expiry;
  return {};
}
Result ChunkServerMembership::MetaHeartbeat() {
  if(!MayServe(kytestore::SystemUtil::MonotonicMicros()))
    return {Code::kUnavailable,"awaiting root registration"};
  auto result=clients_.meta.Heartbeat(report_.node_id,report_.disk_ids.front(),session_);
  if(!result.ok())
    LOG_EVERY_N_SECONDS(WARNING,5,"meta_heartbeat node=%s disk=%s code=%s detail=%s",report_.node_id.c_str(),
        report_.disk_ids.front().c_str(),kytestore::client::CodeName(result.code),result.message.c_str());
  return result;
}
}

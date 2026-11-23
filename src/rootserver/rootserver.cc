#include "kyte/rootserver.h"
#include "kyte/protocol/root_rpc.h"
#include "kyte/io_deadline.h"
#include "kytestore/log.h"
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <poll.h>
#include <unistd.h>

namespace kyte::v2 {
class RootSocket {
 public:
  static bool Transfer(int fd, root::RootWire::Frame& frame, bool send_frame, const local::IoDeadline& deadline) {
    size_t done = 0;
    while (done < frame.size()) {
      auto remaining = deadline.Remaining();
      if (!remaining) return false;
      pollfd event{fd, static_cast<short>(send_frame ? POLLOUT : POLLIN), 0};
      int ready = ::poll(&event,1,static_cast<int>((remaining+999)/1000));
      if (ready<0 && errno==EINTR) continue;
      if (ready<=0) return false;
      auto n = send_frame ? ::send(fd,frame.data()+done,frame.size()-done,MSG_NOSIGNAL) :
                            ::recv(fd,frame.data()+done,frame.size()-done,0);
      if (n<0 && (errno==EINTR || errno==EAGAIN)) continue;
      if (n<=0) return false;
      done += static_cast<size_t>(n);
    }
    return true;
  }
};
RootServer::~RootServer() { Close(); }
Status RootServer::Initialize(const RootServerOptions& options) {
  auto status = lifecycle_.CheckCanInitialize();
  if (!status.ok()) return status;
  status = Validate(options.metastore);
  if (!status.ok()) return status;
  in_addr addr{};
  if (inet_pton(AF_INET,options.listen_address.c_str(),&addr)!=1 || options.listen_address.find('\0')!=std::string::npos ||
      !options.workers || options.workers>RootServerOptions::kMaxWorkers)
    return Status::InvalidConfig("invalid RootServer IPv4 listen address or worker count");
  options_ = options;
  lifecycle_.MarkInitialized();
  return {};
}
Status RootServer::Start() {
  if (state()!=ModuleState::kInitialized) return Status::InvalidState("start requires successful initialization");
  auto opened = root::RootStore::Open(options_.metastore,store_);
  if (opened.ok()) opened = store_->Schema(root::RootStore::SchemaAction::Check);
  if (!opened.ok()) return {ErrorCode::kStartupFailed,opened.message};
  listener_ = ::socket(AF_INET,SOCK_STREAM|SOCK_CLOEXEC,0);
  sockaddr_in address{};
  address.sin_family=AF_INET; address.sin_port=htons(options_.port);
  inet_pton(AF_INET,options_.listen_address.c_str(),&address.sin_addr);
  int reuse=1;
  socklen_t length=sizeof(address);
  if (listener_<0 || setsockopt(listener_,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof(reuse))<0 ||
      ::bind(listener_,reinterpret_cast<sockaddr*>(&address),sizeof(address))<0 || ::listen(listener_,128)<0 ||
      getsockname(listener_,reinterpret_cast<sockaddr*>(&address),&length)<0) {
    auto message = std::string("RootServer listener: ")+strerror(errno);
    StopListener();
    return {ErrorCode::kStartupFailed,std::move(message)};
  }
  bound_port_=ntohs(address.sin_port);
  try {
    for (unsigned i=0; i<options_.workers; ++i) workers_.emplace_back(&RootServer::Serve,this);
  } catch (const std::exception& error) {
    StopListener();
    return {ErrorCode::kStartupFailed,error.what()};
  }
  return lifecycle_.Start();
}
void RootServer::Handle(int fd) {
  root::RootWire::Frame frame{};
  local::IoDeadline deadline(RootServerOptions::kFrameTimeoutUs);
  if (!RootSocket::Transfer(fd,frame,false,deadline)) return;
  root::RootWire::Request req{};
  root::RootWire::Reply reply{};
  reply.heartbeat.status = root::RootWire::Decode(frame,req);
  if (reply.heartbeat.status.ok()) {
    if (req.op==root::RootWire::Request::Report) reply.heartbeat=store_->Report(req.report,req.session);
    else reply.heartbeat.status=store_->Resolve(req.report.node_id,req.report.disk_ids[0],reply.endpoint,deadline.Remaining());
  }
  root::RootWire::Encode(reply,frame);
  RootSocket::Transfer(fd,frame,true,deadline);
}
void RootServer::Serve() {
  for (;;) {
    int fd=::accept4(listener_,nullptr,nullptr,SOCK_CLOEXEC|SOCK_NONBLOCK);
    if (fd<0) {
      if (errno==EINTR || errno==ECONNABORTED) continue;
      if (errno==EINVAL || errno==EBADF) return;
      LOG_EVERY_N_SECONDS(WARNING,5,"RootServer accept failed errno=%d",errno);
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }
    try { Handle(fd); }
    catch (const std::exception& error) { LOG_EVERY_N_SECONDS(ERROR,5,"RootServer request failed detail=%s",error.what()); }
    ::close(fd);
  }
}
void RootServer::StopListener() noexcept {
  if (listener_>=0) ::shutdown(listener_,SHUT_RDWR);
  for (auto& worker:workers_) worker.join();
  workers_.clear();
  if (listener_>=0) ::close(listener_);
  listener_=-1; bound_port_=0; store_.reset();
}
void RootServer::Stop() noexcept { StopListener(); lifecycle_.Stop(); }
void RootServer::Close() noexcept { Stop(); lifecycle_.Close(); }
}  // namespace kyte::v2

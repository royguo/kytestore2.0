#include <curl/curl.h>

#include <memory>

#include "kyte/protocol/control_socket.h"
#include "kyte/protocol/native_control.h"
#include "kytestore/common/text.h"
#include "root_call.h"

namespace kyte::protocol {
using root::Code;
using root::Result;
Result NativeControl::Send(const root::ChunkServerEndpoint& target, const ControlFrame::Frame& request,
                           const v2::local::IoDeadline& deadline, bool& submitted,
                           const std::function<Result(int)>& receive) {
  // Connect-only uses libcurl's bounded asynchronous resolver. The stream carries control frames.
  static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
  if (initialized != CURLE_OK || !(curl_version_info(CURLVERSION_NOW)->features & CURL_VERSION_ASYNCHDNS))
    return {Code::kUnsupported, "native control client requires libcurl with asynchronous DNS"};
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> conn(curl_easy_init(), curl_easy_cleanup);
  const auto url = kytestore::text::Concat({"http://", target.ip, ":", std::to_string(target.port)});
  const long timeout = static_cast<long>((deadline.Remaining() + 999) / 1000);
  if (!conn) return {Code::kOutOfMemory, "cannot allocate control connection"};
  if (!timeout) return {Code::kDeadlineExceeded, "control connection deadline expired"};
  auto* c = conn.get();
  if (curl_easy_setopt(c, CURLOPT_URL, url.c_str()) != CURLE_OK || curl_easy_setopt(c, CURLOPT_PROXY, "") != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_CONNECT_ONLY, 1L) != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L) != CURLE_OK ||
      curl_easy_setopt(c, CURLOPT_TIMEOUT_MS, timeout) != CURLE_OK || curl_easy_perform(c) != CURLE_OK)
    return {Code::kUnavailable, "control connection failed"};
  curl_socket_t fd = CURL_SOCKET_BAD;
  if (curl_easy_getinfo(c, CURLINFO_ACTIVESOCKET, &fd) != CURLE_OK || fd == CURL_SOCKET_BAD)
    return {Code::kUnavailable, "control connection has no socket"};
  submitted = true;
  auto frame = request;
  if (!ControlSocket::Transfer(fd, frame, true, deadline)) return {Code::kUnavailable, "control frame send failed"};
  return receive(fd);
}
}  // namespace kyte::protocol

namespace kyte::root {
Result NativeRootTransport(const ChunkServerEndpoint& target, RootCall& call) {
  return protocol::NativeControl::Send(target, call.frame, call.deadline, call.submitted, [&](int fd) {
    return call.Receive([&](auto& data) { return protocol::ControlSocket::Transfer(fd, data, false, call.deadline); });
  });
}
}  // namespace kyte::root

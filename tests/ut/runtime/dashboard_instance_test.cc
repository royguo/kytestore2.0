#include "common/dashboard.h"
#include "protocol/control_socket.h"
#include "rootserver/membership.h"
#include "ut/common/loopback_socket.h"

namespace kytestore::tests::dashboard_instance {
using namespace kyte::dashboard;
static std::string Request(uint16_t port, std::string request) {
  auto socket = LoopbackSocket(port);
  request += " HTTP/1.1\r\nHost: localhost\r\n\r\n";
  assert(kyte::protocol::ControlSocket::Transfer(socket.value, request, true, kyte::v2::local::IoDeadline(2000000)));
  std::string response;
  std::array<char, 4096> buffer{};
  for (;;) {
    auto n = ::recv(socket.value, buffer.data(), buffer.size(), 0);
    if (n < 0 && errno == EINTR) continue;
    assert(n >= 0);
    if (!n) break;
    response.append(buffer.data(), static_cast<size_t>(n));
  }
  const auto length = response.find("Content-Length: ");
  const auto body = response.find("\r\n\r\n");
  assert(length != response.npos && body != response.npos);
  assert(std::stoul(response.substr(length + sizeof("Content-Length: ") - 1)) == response.size() - body - 4);
  return response;
}
int Entry(int, char**) {
  ProcessDashboard dashboard;
  assert(dashboard.Start({}, "rootserver", {}).ok() && dashboard.Advertisement("127.0.0.1").empty());
  Options options;
  options.address = "0.0.0.0";
  options.port = 0;
  assert(dashboard.Start(options, "chunkserver", {}).ok());
  assert(dashboard.Advertisement("").empty() && dashboard.Advertisement("0.0.0.0").empty());
  const auto route = dashboard.Advertisement("127.0.0.1");
  assert(kyte::root::MembershipPolicy::ValidDashboard(route));
  const auto port = static_cast<uint16_t>(std::stoul(route.substr(route.find(':') + 1)));
  const auto old_id = route.substr(route.find('/') + 1);
  const auto expect = [&](std::string path, int code, std::string_view id) {
    auto response = Request(port, std::move(path));
    assert(response.starts_with("HTTP/1.1 " + std::to_string(code) + " "));
    assert(response.find("X-Kyte-Dashboard-Instance: " + std::string(id) + "\r\n") != response.npos);
    return response.substr(response.find("\r\n\r\n") + 4);
  };
  assert(expect("GET /api/status", 200, old_id).find("\"sample_current\":false") != std::string::npos);
  expect("GET /metrics?instance=" + old_id, 503, old_id);
  dashboard.PublishMetrics(std::make_shared<const std::string>("old_metric 1\n# EOF\n"));
  assert(expect("GET /metrics", 200, old_id) == "old_metric 1\n# EOF\n");
  assert(expect("GET /metrics?instance=" + old_id, 200, old_id) == "old_metric 1\n# EOF\n");
  assert(expect("GET /metrics?instance=", 409, old_id).find("old_metric") == std::string::npos);
  expect("POST /metrics", 405, old_id);
  expect("GET /unknown", 404, old_id);
  expect("GET /api/logs?before=*", 400, old_id);
  dashboard.Stop();
  assert(dashboard.Advertisement("127.0.0.1").empty());

  // Reuse the exact endpoint across a restart. A scraper carrying the former instance cannot see the new metrics.
  options.address = "127.0.0.1";
  options.port = port;
  assert(dashboard
             .Start(options, "rootserver", {},
                    [](Sample& s, std::string& phase, std::string& metrics) {
                      s.queues[0] = {"store", "pool", 2};
                      phase = "serving";
                      metrics = "new_metric 2\n# EOF\n";
                    })
             .ok());
  const auto next_route = dashboard.Advertisement("127.0.0.2");
  const auto next = next_route.substr(next_route.find('/') + 1);
  assert(next_route.starts_with("127.0.0.1:") && kyte::root::MembershipPolicy::ValidDashboard(next_route) &&
         next != old_id);
  assert(expect("GET /metrics?instance=" + old_id, 409, next).find("new_metric") == std::string::npos);
  assert(expect("GET /metrics?instance=" + next, 200, next) == "new_metric 2\n# EOF\n");
  auto overview = expect("GET /api/status", 200, next);
  assert(overview.find("\"sample_current\":true") != overview.npos && overview.find("\"store\"") != overview.npos);
  dashboard.Stop();
  return 0;
}
}  // namespace kytestore::tests::dashboard_instance

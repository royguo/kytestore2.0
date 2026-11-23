#include "tool.h"
#include "kytestore/system_util.h"
#include <curl/curl.h>
#include <cmath>
#include <cstdlib>
#include <memory>
#include <sstream>

namespace kytestore::tools {
class AdminStatus {
 public:
  static Result Fetch(CURL* connection, const std::string& url, std::string& response) {
    response.clear();
    curl_easy_setopt(connection, CURLOPT_URL, url.c_str());
    curl_easy_setopt(connection, CURLOPT_PROTOCOLS_STR, "http");
    curl_easy_setopt(connection, CURLOPT_PROXY, "");
    curl_easy_setopt(connection, CURLOPT_TIMEOUT_MS, 5000L);
    curl_easy_setopt(connection, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(connection, CURLOPT_WRITEFUNCTION, &Receive);
    curl_easy_setopt(connection, CURLOPT_WRITEDATA, &response);
    const auto rc = curl_easy_perform(connection);
    if (rc != CURLE_OK)
      return {rc == CURLE_OPERATION_TIMEDOUT ? Code::kIoTimeout : Code::kIoError, curl_easy_strerror(rc)};
    long status = 0;
    curl_easy_getinfo(connection, CURLINFO_RESPONSE_CODE, &status);
    if (status != 200) return {Code::kUnavailable, "admin HTTP status " + std::to_string(status)};
    return {};
  }
  static size_t Receive(char* data, size_t size, size_t count, void* context) noexcept {
    auto& response = *static_cast<std::string*>(context);
    constexpr size_t limit = 1U << 20;
    if (size && count > (limit - response.size()) / size) return 0;
    try {
      response.append(data, size * count);
      return size * count;
    } catch (...) {
      return 0;
    }
  }
  static bool Selected(std::string_view name) {
    if (name == "kytestore_metrics_snapshot_timestamp_seconds") return true;
    constexpr std::string_view prefix = "kytestore_chunkserver_";
    if (!name.starts_with(prefix)) return false;
    name.remove_prefix(prefix.size());
    return name.starts_with("disk_") || name == "queue_depth" || name == "chunk_meta_checkpoint_generation" ||
           name == "chunk_journal_sn" || name == "scrub_repair_attempts_total" ||
           name == "scrub_repair_completed_total" || name == "replica_repair_attempts_total" ||
           name == "replica_repair_completed_total" || name == "store_fenced" ||
           name == "metadata_state_records" || name == "reclaim_pending_chunks";
  }
  static Value Sample(std::string value) {
    uint64_t integer;
    if (SystemUtil::ParseUnsigned(value, integer)) return integer;
    char* end = nullptr;
    const double decimal = std::strtod(value.c_str(), &end);
    if (end != value.data() && end == value.data() + value.size() && std::isfinite(decimal)) return decimal;
    return value;
  }
};

Result ChunkTools::Status(const Options& o, Report& out) {
  if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) return {Code::kInternal, "initialize HTTP client"};
  struct CurlRuntime {
    ~CurlRuntime() {
      curl_global_cleanup();
    }
  } runtime;
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> connection(curl_easy_init(), curl_easy_cleanup);
  if (!connection) return {Code::kOutOfMemory, "create HTTP client"};
  const auto base = "http://" + o.host + ":" + std::to_string(o.port);
  std::string body;
  auto result = AdminStatus::Fetch(connection.get(), base + "/stats", body);
  if (!result.ok()) return result;
  std::istringstream stats(body);
  std::string token;
  if (!(stats >> token) || token != "OK") return {Code::kProtocolError, "unexpected response to GET /stats"};
  while (stats >> token) {
    const auto sep = token.find('=');
    if (sep == token.npos || !sep) continue;
    out.fields.emplace_back(token.substr(0, sep), AdminStatus::Sample(token.substr(sep + 1)));
  }
  result = AdminStatus::Fetch(connection.get(), base + "/metrics", body);
  if (!result.ok()) return result;
  auto& samples = out.tables["metrics"];
  std::istringstream metrics(std::move(body));
  for (std::string line; std::getline(metrics, line);) {
    const auto label = line.find('{'), separator = line.rfind(' ');
    if (separator == line.npos) continue;
    const auto name = line.substr(0, std::min(label, separator));
    if (!AdminStatus::Selected(name)) continue;
    Row row{{"name", name}, {"value", AdminStatus::Sample(line.substr(separator + 1))}};
    if (label < separator) row.emplace_back("labels", line.substr(label, separator - label));
    samples.push_back(std::move(row));
  }
  return samples.empty() ? Result{Code::kProtocolError, "no ChunkServer metrics in response"} : Result{};
}
}  // namespace kytestore::tools

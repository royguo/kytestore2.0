#include <curl/curl.h>
#include <photon/thread/thread.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <memory>
#include <optional>
#include <thread>

#include "common/log.h"
#include "common/system_util.h"
#include "common/thread_placement.h"
#include "service/maintenance_scheduler.h"
#include "service/metrics.h"
#include "transport/photon_chunk.h"

namespace kyte::v2::local {
// Used only on the helper. The multi API keeps log/cache publication running
// while a receiver is slow; every transfer has a finite deadline.
class RemoteWriteTransport {
 public:
  ~RemoteWriteTransport() {
    Cancel();
    if (easy_) curl_easy_cleanup(easy_);
    if (multi_) curl_multi_cleanup(multi_);
    if (headers_) curl_slist_free_all(headers_);
  }
  Result Initialize(const MetricsOptions& o) {
    static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
    if (initialized != CURLE_OK || !(curl_version_info(CURLVERSION_NOW)->features & CURL_VERSION_ASYNCHDNS))
      return {Code::kUnsupported, "metrics requires libcurl with asynchronous DNS"};
    easy_ = curl_easy_init();
    multi_ = curl_multi_init();
    if (!easy_ || !multi_) return {Code::kOutOfMemory, {}};
    for (const char* header : {"Content-Type: application/x-protobuf", "Content-Encoding: snappy",
                               "X-Prometheus-Remote-Write-Version: 0.1.0", "Expect:"})
      AddHeader(header);
    if (!o.bearer_token_file.empty()) {
      std::ifstream input(o.bearer_token_file, std::ios::binary);
      if (!input) return {Code::kInvalidArgument, "cannot read metrics bearer-token file"};
      char bytes[4097];
      input.read(bytes, sizeof(bytes));
      const auto n = input.gcount();
      if (n <= 0 || n > 4096) return {Code::kInvalidArgument, "metrics bearer token must be 1..4096 bytes"};
      std::string token(bytes, n);
      while (!token.empty() && (token.back() == '\r' || token.back() == '\n')) token.pop_back();
      if (token.empty() || token.find_first_not_of(
                               "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~+/=") != token.npos)
        return {Code::kInvalidArgument, "invalid metrics bearer token"};
      AddHeader(("Authorization: Bearer " + token).c_str());
    }
    if (!o.ca_file.empty()) {
      std::ifstream input(o.ca_file);
      if (!input) return {Code::kInvalidArgument, "cannot read metrics CA file"};
      curl_easy_setopt(easy_, CURLOPT_CAINFO, o.ca_file.c_str());
    }
    curl_easy_setopt(easy_, CURLOPT_URL, o.remote_write_url.c_str());
    curl_easy_setopt(easy_, CURLOPT_PROTOCOLS_STR, "http,https");
    curl_easy_setopt(easy_, CURLOPT_FOLLOWLOCATION, 0L);
    curl_easy_setopt(easy_, CURLOPT_PROXY, "");
    curl_easy_setopt(easy_, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(easy_, CURLOPT_USERAGENT, "kytestore-metrics/" KYTE_VERSION);
    curl_easy_setopt(easy_, CURLOPT_HTTPHEADER, headers_);
    curl_easy_setopt(easy_, CURLOPT_POST, 1L);
    curl_easy_setopt(easy_, CURLOPT_WRITEFUNCTION, &Discard);
    curl_easy_setopt(easy_, CURLOPT_WRITEDATA, this);
    curl_easy_setopt(easy_, CURLOPT_HEADERFUNCTION, &Header);
    curl_easy_setopt(easy_, CURLOPT_HEADERDATA, this);
    curl_easy_setopt(easy_, CURLOPT_SSL_VERIFYPEER, 1L);
    curl_easy_setopt(easy_, CURLOPT_SSL_VERIFYHOST, 2L);
    curl_multi_setopt(multi_, CURLMOPT_MAX_TOTAL_CONNECTIONS, 1L);
    return {};
  }
  bool Begin(std::string payload, uint64_t timeout_ms) {
    Cancel();
    payload_ = std::move(payload);
    response_bytes_ = 0;
    retry_after_ms_ = 0;
    curl_easy_setopt(easy_, CURLOPT_POSTFIELDS, payload_.data());
    curl_easy_setopt(easy_, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(payload_.size()));
    curl_easy_setopt(easy_, CURLOPT_TIMEOUT_MS, static_cast<long>(timeout_ms));
    curl_easy_setopt(easy_, CURLOPT_CONNECTTIMEOUT_MS, static_cast<long>(std::min<uint64_t>(timeout_ms, 1000)));
    active_ = curl_multi_add_handle(multi_, easy_) == CURLM_OK;
    return active_;
  }
  std::optional<long> Poll() {
    if (!active_) return std::nullopt;
    int running = 0;
    if (curl_multi_perform(multi_, &running) != CURLM_OK) {
      Cancel();
      return 0;
    }
    int left = 0;
    while (auto* message = curl_multi_info_read(multi_, &left)) {
      if (message->msg != CURLMSG_DONE) continue;
      long status = 0;
      curl_easy_getinfo(easy_, CURLINFO_RESPONSE_CODE, &status);
      // Truncated/failed successful responses are retried; a received 4xx is
      // definitive even if its diagnostic body exceeds our fixed read cap.
      if (message->data.result != CURLE_OK && status < 400) status = 0;
      Cancel();
      return status;
    }
    int events = 0;
    curl_multi_poll(multi_, nullptr, 0, 20, &events);
    return std::nullopt;
  }
  void Cancel() noexcept {
    if (active_) curl_multi_remove_handle(multi_, easy_);
    active_ = false;
  }
  uint64_t RetryAfterMs() const noexcept { return retry_after_ms_; }

 private:
  void AddHeader(const char* text) {
    auto* list = curl_slist_append(headers_, text);
    if (!list) throw std::bad_alloc();
    headers_ = list;
  }
  static size_t Discard(char*, size_t size, size_t count, void* context) noexcept {
    auto& self = *static_cast<RemoteWriteTransport*>(context);
    const size_t bytes = size * count;
    if (bytes > 65536 - self.response_bytes_) return 0;
    self.response_bytes_ += bytes;
    return bytes;
  }
  static size_t Header(char* data, size_t size, size_t count, void* context) noexcept {
    const size_t bytes = size * count;
    std::string_view line(data, bytes);
    constexpr std::string_view key = "retry-after:";
    if (line.size() >= key.size()) {
      bool matches = true;
      for (size_t i = 0; i < key.size(); ++i) {
        char c = line[i];
        if (c >= 'A' && c <= 'Z') c += 32;
        if (c != key[i]) matches = false;
      }
      if (matches) {
        line.remove_prefix(key.size());
        while (!line.empty() && (line.front() == ' ' || line.front() == '\t')) line.remove_prefix(1);
        while (!line.empty() && (line.back() == '\r' || line.back() == '\n' || line.back() == ' '))
          line.remove_suffix(1);
        uint64_t seconds = 0;
        if (kytestore::SystemUtil::ParseUnsigned(line, seconds))
          static_cast<RemoteWriteTransport*>(context)->retry_after_ms_ = std::min<uint64_t>(seconds, 60) * 1000;
      }
    }
    return bytes;
  }
  CURL* easy_ = nullptr;
  CURLM* multi_ = nullptr;
  curl_slist* headers_ = nullptr;
  bool active_ = false;
  std::string payload_;
  size_t response_bytes_ = 0;
  uint64_t retry_after_ms_ = 0;
};

struct ChunkServerMetricsReporter::Impl {
  PhotonChunkServer& service;                            // ChunkServer supplying measurements.
  MetricsOptions options;                                // Remote-write and labeling options.
  std::atomic<uint64_t> timeout_ms;                      // Current HTTP upload timeout in milliseconds.
  Source extra;                                          // Optional callback supplying additional measurements.
  const long owner = kytestore::SystemUtil::ThreadId();  // Thread owning snapshot collection.
  kytestore::memory::Reservation external;               // Memory reservation for reporter resources.
  std::thread worker;                                    // Thread encoding and uploading metrics.
  std::atomic<bool> stopping{false};                     // Stop requested.
  std::atomic<bool> ready{false};                        // Reporter worker finished initialization.
  std::atomic<bool> exited{false};                       // Reporter worker exited.
  Result startup;                                        // Worker initialization result.
  std::array<MetricsSnapshot, MetricsOptions::kQueueSlots> snapshots{};  // Bounded ring of aggregate snapshots.
  std::atomic<uint64_t> produced{0};                                     // Producer position in the snapshot ring.
  std::atomic<uint64_t> consumed{0};                                     // Consumer position in the snapshot ring.
  std::atomic<uint32_t> wake_sequence{0};                                // Sequence used to wake the worker.
  std::atomic<uint64_t> published{0};                                    // Snapshots published to the ring.
  std::atomic<uint64_t> snapshot_skips{0};                               // Collection cycles skipped.
  std::atomic<uint64_t> queue_skips{0};                                  // Enqueues skipped at the queue bound.
  std::atomic<uint64_t> encode_failures{0};                              // Errors encoding a snapshot.
  std::atomic<uint64_t> attempts{0};                                     // Upload attempts.
  std::atomic<uint64_t> successes{0};                                    // Successful uploads.
  std::atomic<uint64_t> retries{0};                                      // Retried uploads.
  std::atomic<uint64_t> permanent_failures{0};                           // Permanent remote-write failures.
  std::atomic<uint64_t> shutdown_drops{0};                               // Snapshots dropped on shutdown.
  std::atomic<uint64_t> queued{0};                                       // Current queue depth.
  std::atomic<uint64_t> last_success_ms{0};                              // Last successful upload time in milliseconds.
  std::atomic<uint64_t> last_http_status{0};                             // Latest remote HTTP status.
  std::atomic<uint64_t> cached_at_us{0};                                 // Monotonic cache timestamp in microseconds.
  std::atomic<uint64_t> queued_peak{0};                                  // Peak queue occupancy.
  std::atomic<uint64_t> oldest_queued_at{0};                             // Time the oldest queued snapshot entered.
  std::shared_ptr<const std::string> cached;                             // Latest immutable rendered metrics.
  uint64_t started_ms = 0;                                               // Process start time in milliseconds.
  uint64_t sequence = 0;                                                 // Sequence assigned to the next snapshot.
  MaintenanceScheduler* scheduler = nullptr;                             // Scheduler triggering collection.
  std::atomic<uint64_t> cached_snapshots{0};                             // Number of cached snapshot publications.
  explicit Impl(PhotonChunkServer& value, MetricsOptions settings, Source source)
      : service(value), options(std::move(settings)), timeout_ms(options.timeout_ms), extra(std::move(source)) {}
  void CheckOwner() const {
    if (owner != kytestore::SystemUtil::ThreadId()) std::terminate();
  }
  void WakeWorker() noexcept {
    wake_sequence.fetch_add(1, std::memory_order_release);
    wake_sequence.notify_one();
  }
  MetricsReporterStats Stats() const {
    // Read completions before attempts so a concurrent successful send cannot
    // make the sampled success count exceed its sampled attempt count.
    const auto completed = successes.load();
    const auto tail = consumed.load(), head = produced.load();
    const auto oldest = oldest_queued_at.load();
    const auto age = oldest ? kytestore::SystemUtil::MonotonicMicros() - oldest : 0;
    return {published.load(),
            snapshot_skips.load(),
            queue_skips.load(),
            encode_failures.load(),
            attempts.load(),
            completed,
            retries.load(),
            permanent_failures.load(),
            shutdown_drops.load(),
            queued.load(),
            last_success_ms.load(),
            last_http_status.load(),
            queued_peak.load(),
            age,
            std::min<uint64_t>(MetricsOptions::kQueueSlots, head - tail),
            cached_snapshots.load()};
  }
  Result Publish(bool summary) {
    const auto head = produced.load(std::memory_order_relaxed);
    if (head - consumed.load(std::memory_order_acquire) >= snapshots.size()) {
      ++snapshot_skips;
      return {Code::kBusy, {}};
    }
    auto& s = snapshots[head % snapshots.size()];
    s = {};
    s.sequence = ++sequence;
    s.monotonic_us = kytestore::SystemUtil::MonotonicMicros();
    s.timestamp_ms = kytestore::SystemUtil::UnixMillis();
    s.start_time_ms = started_ms;
    s.interval_seconds = options.interval_seconds;
    s.log_summary = summary;
    s.rpc = service.GetMetricsSnapshot();
    s.transport = service.GetRpcAdmissionStats();
    s.admission = service.GetAdmissionSnapshot();
    s.admission_config = service.GetAdmissionConfig();
    s.memory = kytestore::memory::GetBudgetSnapshot();
    try {
      if (extra) extra(s);
    } catch (const std::bad_alloc&) {
      ++snapshot_skips;
      return {Code::kOutOfMemory, {}};
    } catch (...) {
      ++snapshot_skips;
      return {Code::kInternal, {}};
    }
    ++published;
    s.reporter = Stats();
    produced.store(head + 1, std::memory_order_release);
    WakeWorker();
    return {};
  }
  bool Pop(MetricsSnapshot& s) {
    const auto tail = consumed.load(std::memory_order_relaxed);
    if (tail == produced.load(std::memory_order_acquire)) return false;
    s = snapshots[tail % snapshots.size()];
    consumed.store(tail + 1, std::memory_order_release);
    return true;
  }
  void Run() noexcept {
    try {
      if (kytestore::ThreadPlacement::BindHelper("kyte-metrics") != 0)
        startup = {Code::kIoError, "bind metrics helper"};
      RemoteWriteTransport transport;
      if (startup.ok() && !options.remote_write_url.empty()) startup = transport.Initialize(options);
      ready.store(true, std::memory_order_release);
      if (startup.ok()) Loop(transport);
    } catch (const std::bad_alloc&) {
      if (!ready.load()) startup = {Code::kOutOfMemory, {}};
      ++encode_failures;
      LOG(ERROR, "metrics worker stopped: out_of_memory");
    } catch (...) {
      if (!ready.load()) startup = {Code::kInternal, {}};
      ++encode_failures;
      LOG(ERROR, "metrics worker stopped: internal error");
    }
    ready.store(true, std::memory_order_release);
    exited.store(true, std::memory_order_release);
  }
  void Loop(RemoteWriteTransport& transport) {
    std::array<MetricsSnapshot, MetricsOptions::kQueueSlots> queue{};
    size_t front = 0, count = 0;
    MetricsSnapshot previous{}, s{};
    uint64_t last_timestamp = 0, next_attempt = 0, backoff_ms = 500, stop_deadline = 0;
    bool active = false, closing = false;
    for (;;) {
      // Observe the generation before checking either predicate. A publish or
      // stop racing the empty-queue check must also wake the helper.
      const auto sequence = wake_sequence.load(std::memory_order_acquire);
      const auto now = kytestore::SystemUtil::MonotonicMicros();
      if (stopping.load(std::memory_order_acquire) && !closing) {
        closing = true;
        transport.Cancel();
        active = false;
        shutdown_drops += count;
        count = 0;
        queued = 0;
        oldest_queued_at = 0;
        // Graceful stale markers are best effort, with at most one second to
        // finish. SIGKILL cannot send them; freshness/absence alerts remain needed.
        const auto wall = kytestore::SystemUtil::UnixMillis();
        if (!last_timestamp || wall <= last_timestamp || options.remote_write_url.empty()) break;
        previous.timestamp_ms = wall;
        try {
          active = transport.Begin(MetricsEncoder::RemoteWrite(previous, options, true), 1000);
        } catch (...) {
          ++encode_failures;
          break;
        }
        stop_deadline = now + 1000000;
        if (!active) break;
      }
      if (closing) {
        if (now >= stop_deadline || transport.Poll().has_value()) break;
        continue;
      }
      while (Pop(s)) {
        if (s.log_summary) MetricsEncoder::LogSummary(s, previous.monotonic_us ? previous : s, options);
        previous = s;
        try {
          auto exposition = std::make_shared<const std::string>(MetricsEncoder::OpenMetrics(s, options));
          std::atomic_store_explicit(&cached, std::move(exposition), std::memory_order_release);
          ++cached_snapshots;
          cached_at_us.store(s.monotonic_us, std::memory_order_release);
        } catch (...) {
          ++encode_failures;
        }
        if (options.remote_write_url.empty()) continue;
        if (s.timestamp_ms <= last_timestamp) {
          ++queue_skips;
          LOG_EVERY_N_SECONDS(WARNING, 30, "metrics clock did not advance; skipping remote sample");
        } else if (count == queue.size())
          ++queue_skips;
        else {
          queue[(front + count) % queue.size()] = s;
          ++count;
          queued = count;
          queued_peak = std::max<uint64_t>(queued_peak.load(), count);
          if (count == 1) oldest_queued_at = s.monotonic_us;
          last_timestamp = s.timestamp_ms;
        }
      }
      if (active) {
        auto status = transport.Poll();
        if (status) {
          active = false;
          last_http_status = *status;
          if (*status >= 200 && *status < 300) {
            ++successes;
            last_success_ms = kytestore::SystemUtil::UnixMillis();
          } else if (*status == 0 || *status == 429 || *status >= 500) {
            ++retries;
            // Stable bounded jitter; same serialized sample/timestamp on retry.
            const uint64_t jitter = (attempts.load() * 137 + previous.start_time_ms) % 101;
            next_attempt = now + std::max(backoff_ms + jitter, transport.RetryAfterMs()) * 1000;
            backoff_ms = std::min<uint64_t>(backoff_ms * 2, 30000);
            LOG_EVERY_N_SECONDS(WARNING, 30, "metrics remote-write retry: http_status=%ld queued=%zu", *status, count);
            continue;
          } else {
            ++permanent_failures;
            LOG_EVERY_N_SECONDS(WARNING, 30,
                                "metrics remote-write rejected: http_status=%ld; request will not be retried", *status);
          }
          front = (front + 1) % queue.size();
          --count;
          queued = count;
          oldest_queued_at = count ? queue[front].monotonic_us : 0;
          backoff_ms = 500;
          next_attempt = 0;
        }
      }
      if (!active && count && now >= next_attempt) {
        try {
          active = transport.Begin(MetricsEncoder::RemoteWrite(queue[front], options),
                                   timeout_ms.load(std::memory_order_relaxed));
          ++attempts;
          if (!active) {
            ++retries;
            next_attempt = now + 1000000;
          }
        } catch (...) {
          ++encode_failures;
          // Retain pending samples on temporary memory pressure.
          next_attempt = now + 1000000;
        }
      }
      if (!active && !count)
        wake_sequence.wait(sequence, std::memory_order_acquire);
      else if (!active)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    transport.Cancel();
  }
};
ChunkServerMetricsReporter::ChunkServerMetricsReporter(PhotonChunkServer& service, MetricsOptions options, Source extra)
    : impl_(std::make_unique<Impl>(service, std::move(options), std::move(extra))) {}
ChunkServerMetricsReporter::~ChunkServerMetricsReporter() { Stop(); }
Result ChunkServerMetricsReporter::Start(MaintenanceScheduler* scheduler) try {
  impl_->CheckOwner();
  if (impl_->worker.joinable()) return {Code::kInvalidArgument, "metrics already started"};
  auto result = MetricsConfig::Validate(impl_->options);
  if (!result.ok()) return result;
  if (impl_->options.node.empty()) return {Code::kInvalidArgument, "metrics node identity required"};
  if (!impl_->external.Acquire(MetricsOptions::kExternalReserveBytes)) return {Code::kOutOfMemory, {}};
  impl_->stopping = false;
  impl_->ready = false;
  impl_->exited = false;
  impl_->startup = {};
  if (!impl_->started_ms) impl_->started_ms = kytestore::SystemUtil::UnixMillis();
  impl_->produced = 0;
  impl_->consumed = 0;
  impl_->worker = std::thread(&Impl::Run, impl_.get());
  while (!impl_->ready.load(std::memory_order_acquire)) photon::thread_usleep(1000);
  result = impl_->startup;
  if (!result.ok()) {
    Stop();
    return result;
  }
  impl_->scheduler = scheduler;
  result = impl_->Publish(false);
  if (!result.ok()) Stop();
  return result;
} catch (const std::bad_alloc&) {
  Stop();
  return {Code::kOutOfMemory, {}};
} catch (...) {
  Stop();
  return {Code::kInternal, {}};
}
void ChunkServerMetricsReporter::Stop() {
  impl_->CheckOwner();
  impl_->stopping.store(true, std::memory_order_release);
  impl_->WakeWorker();
  if (impl_->worker.joinable()) {
    while (!impl_->exited.load(std::memory_order_acquire)) photon::thread_usleep(1000);
    impl_->worker.join();
  }
  impl_->scheduler = nullptr;
  std::atomic_store_explicit(&impl_->cached, std::shared_ptr<const std::string>{}, std::memory_order_release);
  impl_->external.Reset();
}
Result ChunkServerMetricsReporter::Collect() {
  impl_->CheckOwner();
  if (!impl_->worker.joinable() || impl_->exited.load()) return {Code::kIoError, "metrics worker unavailable"};
  return impl_->Publish(true);
}
uint64_t ChunkServerMetricsReporter::TimeoutMs() const { return impl_->timeout_ms.load(std::memory_order_relaxed); }
void ChunkServerMetricsReporter::SetTimeoutMs(uint64_t ms) { impl_->timeout_ms.store(ms, std::memory_order_relaxed); }
uint64_t ChunkServerMetricsReporter::IntervalSeconds() const {
  impl_->CheckOwner();
  return impl_->options.interval_seconds;
}
Result ChunkServerMetricsReporter::SetIntervalSeconds(uint64_t seconds) {
  impl_->CheckOwner();
  if (!MetricsConfig::ValidInterval(seconds))
    return {Code::kInvalidArgument, "metrics_interval_seconds must be 1..86400"};
  if (impl_->scheduler) {
    auto result = impl_->scheduler->SetInterval(MaintenanceTask::Metrics, seconds * 1000000);
    if (!result.ok()) return result;
  }
  impl_->options.interval_seconds = seconds;
  return {};
}
std::shared_ptr<const std::string> ChunkServerMetricsReporter::OpenMetrics() const {
  impl_->CheckOwner();
  const auto age = kytestore::SystemUtil::MonotonicMicros() - impl_->cached_at_us.load(std::memory_order_acquire);
  if (age > impl_->options.interval_seconds * 3000000 || impl_->exited.load()) return {};
  return std::atomic_load_explicit(&impl_->cached, std::memory_order_acquire);
}
MetricsReporterStats ChunkServerMetricsReporter::Stats() const { return impl_->Stats(); }
}  // namespace kyte::v2::local

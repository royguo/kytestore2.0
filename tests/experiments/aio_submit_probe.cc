// Diagnostic only: instrumented wall-clock times are not production throughput.
#include <fcntl.h>
#include <libaio.h>
#include <photon/common/alog.h>
#include <photon/io/aio-wrapper.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/resource.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace kytestore::experiments::aio_submit {
struct Sample {
  uint64_t submit = 0;       // Nanoseconds spent submitting the request.
  uint64_t cq_wait = 0;      // Nanoseconds from submission to observed completion.
  uint64_t resume_wait = 0;  // Nanoseconds from completion to coroutine resumption.
};
long owner = 0;
bool measuring = false;
bool sample_usage = false;
uint64_t submit_calls_with_voluntary = 0, submit_voluntary = 0, submit_involuntary = 0;
iocb* pending = nullptr;
photon::thread* requester = nullptr;
uint64_t submitted_at = 0;
Sample sample;
uint64_t Now() {
  timespec ts{};
  if (::clock_gettime(CLOCK_MONOTONIC_RAW, &ts) != 0) std::abort();
  return uint64_t(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}
void Require(bool value, const char* reason) {
  if (!value) throw std::runtime_error(reason);
}
void Owner() {
  if (::syscall(SYS_gettid) != owner) std::abort();
}
struct File {
  int fd = -1;  // Owned descriptor for the experimental file.
  explicit File(const std::string& path) {
    fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_EXCL | O_DIRECT | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) throw std::runtime_error(std::string("open probe file: ") + std::strerror(errno));
  }
  ~File() {
    if (fd >= 0) ::close(fd);
  }
};
double Quantile(const std::vector<uint64_t>& sorted, double quantile) {
  return sorted[std::min(sorted.size() - 1, size_t(quantile * (sorted.size() - 1)))] / 1000.0;
}
void PrintMetric(unsigned round, const std::string& mode, const char* metric, std::vector<uint64_t>& values) {
  std::sort(values.begin(), values.end());
  std::cout << round << ',' << mode << ',' << metric << ',' << values.size() << ',' << Quantile(values, .50) << ','
            << Quantile(values, .99) << ',' << values.back() / 1000.0 << '\n';
}
void Run(const std::string& directory, const std::string& mode, unsigned round, size_t count) {
  File file(directory + "/" + mode + "." + std::to_string(round));
  const auto bytes = static_cast<off_t>(count * 4096);
  if (mode != "extend") {
    const int error = ::posix_fallocate(file.fd, 0, bytes);
    if (error != 0) throw std::runtime_error(std::string("fallocate unsupported/failed: ") + std::strerror(error));
  }
  alignas(4096) std::array<unsigned char, 4096> page{};
  page.fill(0x5a);
  if (mode == "initialized_overwrite") {
    for (size_t i = 0; i < count; ++i)
      Require(photon::libaio_pwrite(file.fd, page.data(), page.size(), i * page.size()) == 4096,
              "initialize direct write failed");
    // Setup-only sync ensures this is initialized, flushed extent overwrite.
    // Not included in samples and not added to the production request path.
    Require(::fdatasync(file.fd) == 0, "setup fdatasync failed");
  }
  page.fill(0xa5);
  std::vector<uint64_t> submits, cq_waits, resume_waits;
  submits.reserve(count);
  cq_waits.reserve(count);
  resume_waits.reserve(count);
  rusage before{}, after{};
  Require(::getrusage(RUSAGE_THREAD, &before) == 0, "getrusage");
  const auto switches = photon::get_vcpu()->switch_count;
  submit_calls_with_voluntary = submit_voluntary = submit_involuntary = 0;
  measuring = true;
  for (size_t i = 0; i < count; ++i) {
    sample = {};
    auto* fiber = photon::CURRENT;
    const auto result = photon::libaio_pwrite(file.fd, page.data(), page.size(), i * page.size());
    const auto resumed = Now();
    Owner();
    Require(result == 4096 && pending == nullptr && fiber == photon::CURRENT, "write/IO ownership failure");
    sample.resume_wait = resumed - submitted_at;
    submits.push_back(sample.submit);
    cq_waits.push_back(sample.cq_wait);
    resume_waits.push_back(sample.resume_wait);
  }
  measuring = false;
  Require(::getrusage(RUSAGE_THREAD, &after) == 0, "getrusage");
  PrintMetric(round, mode, "io_submit_call_wall_us", submits);
  PrintMetric(round, mode, "submit_return_to_cq_observed_us", cq_waits);
  PrintMetric(round, mode, "submit_return_to_request_resume_us", resume_waits);
  std::cerr << "mode=" << mode << " round=" << round
            << " photon_switches=" << photon::get_vcpu()->switch_count - switches
            << " os_voluntary=" << after.ru_nvcsw - before.ru_nvcsw
            << " os_involuntary=" << after.ru_nivcsw - before.ru_nivcsw
            << " submit_calls_with_voluntary=" << submit_calls_with_voluntary
            << " submit_voluntary=" << submit_voluntary << " submit_involuntary=" << submit_involuntary << '\n';
}
extern "C" int __real_io_submit(io_context_t, long, iocb**);
extern "C" int __real_io_getevents(io_context_t, long, long, io_event*, timespec*);
extern "C" int __wrap_io_submit(io_context_t context, long count, iocb** requests) {
  if (!measuring) return __real_io_submit(context, count, requests);
  Owner();
  if (count != 1 || pending != nullptr) std::abort();
  rusage before{}, after{};
  if (sample_usage && ::getrusage(RUSAGE_THREAD, &before) != 0) std::abort();
  const auto begin = Now();
  const auto result = __real_io_submit(context, count, requests);
  const auto end = Now();
  if (sample_usage) {
    if (::getrusage(RUSAGE_THREAD, &after) != 0) std::abort();
    const auto voluntary = after.ru_nvcsw - before.ru_nvcsw;
    submit_calls_with_voluntary += voluntary > 0;
    submit_voluntary += voluntary;
    submit_involuntary += after.ru_nivcsw - before.ru_nivcsw;
  }
  // QD=1 probe expects no retries. Fail rather than mislabel retries as one call.
  if (result != 1 || requests[0]->data != photon::CURRENT) std::abort();
  sample.submit = end - begin;
  submitted_at = end;
  pending = requests[0];
  requester = photon::CURRENT;
  return result;
}
extern "C" int __wrap_io_getevents(io_context_t context, long min_count, long count, io_event* events,
                                   timespec* timeout) {
  const auto result = __real_io_getevents(context, min_count, count, events, timeout);
  if (!measuring) return result;
  Owner();
  for (int i = 0; i < result; ++i) {
    const auto observed = Now();
    if (events[i].obj != pending || events[i].data != requester) std::abort();
    sample.cq_wait = observed - submitted_at;
    pending = nullptr;
  }
  return result;
}
int RunProbe(int argc, char** argv) {
  if (argc != 3) {
    std::cerr << "usage: aio_submit_probe EMPTY_DIRECTORY PAGE_COUNT\n";
    return 2;
  }
  set_log_output_level(ALOG_ERROR);
  owner = ::syscall(SYS_gettid);
  sample_usage = std::getenv("KYTE_PROBE_RUSAGE") != nullptr;
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) != 0) return 3;
  int code = 0;
  try {
    const auto count = std::stoull(argv[2]);
    Require(count >= 100 && count <= 65536, "page count must be 100..65536");
    struct statfs fs {};
    Require(::statfs(argv[1], &fs) == 0, "statfs");
    std::cerr << "filesystem_magic=0x" << std::hex << fs.f_type << std::dec << " block_size=" << fs.f_bsize
              << " owner_tid=" << owner << " page_bytes=4096 qd=1 no_crc_no_rpc sample_submit_rusage=" << sample_usage
              << '\n';
    std::vector<uint64_t> overhead;
    overhead.reserve(10000);
    for (unsigned i = 0; i < 10000; ++i) {
      const auto begin = Now();
      overhead.push_back(Now() - begin);
    }
    std::cout << std::fixed << std::setprecision(3) << "round,mode,metric,count,p50_us,p99_us,max_us\n";
    PrintMetric(0, "clock_pair", "clock_pair_elapsed_us", overhead);
    const std::array<std::string, 3> modes{"extend", "preallocated_first_write", "initialized_overwrite"};
    for (unsigned round = 0; round < 3; ++round)
      for (unsigned j = 0; j < 3; ++j) Run(argv[1], modes[(j + round) % 3], round + 1, count);
  } catch (const std::exception& e) {
    measuring = false;
    std::cerr << e.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}
}  // namespace kytestore::experiments::aio_submit

int main(int argc, char** argv) { return kytestore::experiments::aio_submit::RunProbe(argc, argv); }

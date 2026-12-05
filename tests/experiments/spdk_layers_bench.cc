#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

#include "chunkserver/spdk_chunk.h"
#include "kytestore/chunk_sdk.h"
#include "spdk_benchmark_access.h"
namespace kytestore::experiments::spdk_layers {
using namespace kyte::v2::local;
using Clock = std::chrono::steady_clock;
template <class R>
void Check(const R& r) {
  if (!r.ok()) throw std::runtime_error(r.message);
}
double Cpu() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return r.ru_utime.tv_sec + r.ru_utime.tv_usec / 1e6 + r.ru_stime.tv_sec + r.ru_stime.tv_usec / 1e6;
}
struct Sample {
  double seconds = 0;      // Elapsed wall-clock seconds.
  double cpu = 0;          // CPU usage measured during the sample.
  std::vector<double> us;  // Operation latency samples in microseconds.
};
template <class Fn>
Sample Measure(size_t n, Fn fn) {
  Sample s;
  s.us.reserve(n);
  const auto cpu = Cpu();
  const auto start = Clock::now();
  for (size_t i = 0; i < n; ++i) {
    const auto begin = Clock::now();
    fn(i);
    s.us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - begin).count());
  }
  s.seconds = std::chrono::duration<double>(Clock::now() - start).count();
  s.cpu = Cpu() - cpu;
  std::sort(s.us.begin(), s.us.end());
  return s;
}
void Print(const char* layer, const char* operation, size_t bytes, size_t n, const Sample& s, const SpdkIoStats& a,
           const SpdkIoStats& b, const SpdkChunkOptions& options) {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  std::cout << layer << ',' << operation << ',' << bytes << ',' << n << ',' << options.batch_pages << ','
            << options.cache_dma_buffers << ',' << n * bytes / s.seconds / (1 << 20) << ',' << s.us[s.us.size() / 2]
            << ',' << s.us[std::min(s.us.size() - 1, size_t(s.us.size() * .99))] << ',' << s.cpu << ',' << r.ru_maxrss
            << ',' << b.submissions - a.submissions << ',' << b.pages - a.pages << ','
            << b.dma_allocations - a.dma_allocations << ',' << b.dma_waits - a.dma_waits << ',' << b.dma_peak << '\n';
}
class VolatileLifecycle : public ChunkLifecycle {
  uint64_t chunk_journal_sn = 0;
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++chunk_journal_sn;
    return {};
  }
  Result PhysicalDelete(uint64_t, uint64_t) override {
    ++chunk_journal_sn;
    return {};
  }
};
void Run(unsigned batch, bool cache, size_t bytes) {
  SpdkChunkOptions options;
  options.batch_pages = batch;
  options.cache_dma_buffers = cache;
  PhotonSpdkChunkFS fs;
  Check(fs.Initialize(options));
  const size_t n = std::max<size_t>(64, (16ULL << 20) / bytes);
  std::cout << "layer,op,payload_bytes,operations,batch_pages,dma_cache,mib_s,p50_us,p99_us,cpu_s,rss_kib,submissions,"
               "pages,dma_allocations,dma_waits,dma_peak\n";
  uint64_t next_id = 1;
  // Raw Blobstore and ChunkFS use equal physical byte counts and overwrite a
  // fixed extent. Setup and raw content checks are outside timing; buffer filling
  // is included. Upper layers include payload verification for every read.
  for (const bool raw : {true, false}) {
    const auto id = next_id++;
    Check(fs.Create(id));
    detail::SpdkBenchAccess::Pin blob;
    Check(detail::SpdkBenchAccess::PinBlob(fs, id, blob));
    const size_t pages = (bytes + kPayloadBytes - 1) / kPayloadBytes;
    auto transfer = [&](bool write) {
      for (size_t start = 0; start < pages;) {
        const auto count = std::min<size_t>(batch, pages - start);
        PageBuffer buffer;
        Check(fs.AcquirePages(count, buffer));
        if (write) std::memset(buffer.data, 'x', count * kPageBytes);
        Check(raw     ? detail::SpdkBenchAccess::Transfer(fs, blob, start + 1, buffer.pages(), write)
              : write ? fs.WritePages(id, start, buffer.pages())
                      : fs.ReadPages(id, start, buffer.pages()));
        start += count;
      }
    };
    for (bool write : {true, false}) {
      const auto before = fs.stats();
      const auto s = Measure(n, [&](size_t) { transfer(write); });
      Print(raw ? "blobstore" : "chunkfs", write ? "write" : "read", bytes, n, s, before, fs.stats(), options);
    }
    for (size_t start = 0; start < pages;) {
      const auto count = std::min<size_t>(batch, pages - start);
      PageBuffer buffer;
      Check(fs.AcquirePages(count, buffer));
      Check(fs.ReadPages(id, start, buffer.pages()));
      const auto* p = reinterpret_cast<const unsigned char*>(buffer.data);
      if (!std::all_of(p, p + count * kPageBytes, [](auto v) { return v == 'x'; }))
        throw std::runtime_error("raw content mismatch");
      start += count;
    }
    blob.Reset();
    Check(fs.Delete(id));
  }
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs, fs.LogicalCapacity());
  VolatileLifecycle lifecycle;
  store.SetLifecycle(&lifecycle);
  PhotonChunkServer server(store);
  Check(server.Start());
  const size_t per_chunk = fs.LogicalCapacity() / bytes;
  std::string input(bytes, '\0');
  for (size_t i = 0; i < bytes; ++i) input[i] = char(i * 31 % 251);
  for (const std::string layer : {"store", "rpc", "sdk"}) {
    const auto first = next_id;
    const size_t chunks = (n + per_chunk - 1) / per_chunk;
    next_id += chunks;
    std::vector<uint64_t> uids(chunks);
    for (size_t i = 0; i < chunks; ++i) {
      Check(store.Create(first + i));
      kyte::v2::local::ChunkInfo info;
      Check(store.GetInfo(first + i, info));
      uids[i] = info.unique_id;
    }
    Sample samples[2];
    SpdkIoStats before[2], after[2];
    if (layer == "sdk") {
      std::atomic<int> ready{0}, go{0}, done{0};
      std::atomic<bool> finished{false};
      std::exception_ptr error;
      const auto port = server.port();
      std::thread worker([&] {
        try {
          kytestore::ChunkSdk sdk;
          kytestore::ChunkSdkOptions sdk_options;
          sdk_options.port = port;
          Check(sdk.Open(sdk_options));
          for (int op = 0; op < 2; ++op) {
            ready.store(op + 1, std::memory_order_release);
            while (go.load(std::memory_order_acquire) < op + 1) std::this_thread::yield();
            samples[op] = Measure(n, [&](size_t i) {
              const auto id = first + i / per_chunk, offset = (i % per_chunk) * bytes;
              if (op == 0)
                Check(sdk.AppendChunk(id, uids[id - first], offset, input));
              else {
                std::string out;
                Check(sdk.ReadChunk(id, offset, bytes, out));
                if (out != input) throw std::runtime_error("SDK content mismatch");
              }
            });
            done.store(op + 1, std::memory_order_release);
          }
          Check(sdk.Shutdown());
        } catch (...) {
          error = std::current_exception();
        }
        finished.store(true, std::memory_order_release);
      });
      // Dedicated handshakes avoid accessing owner-confined FS from the SDK OS thread.
      for (int op = 0; op < 2; ++op) {
        while (ready.load(std::memory_order_acquire) < op + 1 && !finished.load(std::memory_order_acquire))
          photon::thread_yield();
        if (finished.load()) break;
        before[op] = fs.stats();
        go.store(op + 1, std::memory_order_release);
        while (done.load(std::memory_order_acquire) < op + 1 && !finished.load(std::memory_order_acquire))
          photon::thread_yield();
        after[op] = fs.stats();
      }
      while (!finished.load(std::memory_order_acquire)) photon::thread_yield();
      worker.join();
      if (error) std::rethrow_exception(error);
    } else {
      PhotonChunkClient rpc;
      if (layer == "rpc") Check(rpc.Connect("127.0.0.1", server.port()));
      for (int op = 0; op < 2; ++op) {
        before[op] = fs.stats();
        samples[op] = Measure(n, [&](size_t i) {
          const auto id = first + i / per_chunk, offset = (i % per_chunk) * bytes;
          if (op == 0)
            Check(layer == "store" ? store.Append(id, uids[id - first], offset, input)
                                   : rpc.Append(id, uids[id - first], offset, input));
          else {
            std::string out;
            Check(layer == "store" ? store.Read(id, offset, bytes, out) : rpc.Read(id, offset, bytes, out));
            if (out != input) throw std::runtime_error("content mismatch");
          }
        });
        after[op] = fs.stats();
      }
    }
    for (int op = 0; op < 2; ++op)
      Print(layer.c_str(), op == 0 ? "append" : "read", bytes, n, samples[op], before[op], after[op], options);
    for (size_t i = 0; i < chunks; ++i) {
      Check(store.Delete(first + i, uids[i]));
      Check(store.ReclaimDeleted(first + i));
    }
  }
  server.Stop();
  Check(fs.Close());
}
}  // namespace kytestore::experiments::spdk_layers
int main(int argc, char** argv) {
  if (argc != 4) {
    std::cerr << "usage: spdk_layers_bench BATCH_PAGES DMA_CACHE PAYLOAD_BYTES\n";
    return 2;
  }
  set_log_output_level(ALOG_ERROR);
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 3;
  int rc = 0;
  try {
    const size_t bytes = std::stoull(argv[3]);
    if (!bytes || bytes > (1 << 20)) throw std::runtime_error("payload range");
    kytestore::experiments::spdk_layers::Run(std::stoul(argv[1]), std::stoul(argv[2]) != 0, bytes);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    rc = 1;
  }
  photon::fini();
  return rc;
}

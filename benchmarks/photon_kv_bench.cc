#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread11.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "service/maintenance_scheduler.h"
#include "transport/photon_chunk.h"

namespace kytestore::benchmarks::photon_kv {
using namespace kyte::v2::local;
using Clock = std::chrono::steady_clock;
double Seconds(Clock::time_point start) { return std::chrono::duration<double>(Clock::now() - start).count(); }
double Cpu() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return r.ru_utime.tv_sec + r.ru_utime.tv_usec / 1e6 + r.ru_stime.tv_sec + r.ru_stime.tv_usec / 1e6;
}
long Rss() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return r.ru_maxrss;
}
void Check(const Result& r) {
  if (!r.ok()) throw std::runtime_error(r.message);
}
double Percentile(const std::vector<double>& values, double q) {
  if (values.empty()) return 0;
  return values[std::min(values.size() - 1, static_cast<size_t>(q * (values.size() - 1)))];
}
struct Worker {
  PhotonChunkClient client;             // Physical client used by this worker.
  uint64_t id = 0;                      // Target logical Chunk ID.
  uint64_t length = 0;                  // Current Chunk EOF in bytes.
  uint64_t read_offset = 0;             // Starting read offset in bytes.
  uint64_t initial_bytes = 0;           // Bytes seeded before measurement.
  size_t count = 0;                     // Number of operations requested.
  size_t bytes = 0;                     // Payload size per operation in bytes.
  size_t index = 0;                     // Worker ordinal.
  bool reads = false;                   // Issue read requests.
  bool mixed = false;                   // Mix read and write operations.
  bool hot = false;                     // Share a hot Chunk with other workers.
  bool dynamic_tail = false;            // Choose offsets from the changing tail.
  uint64_t* shared_length = nullptr;    // Byte length shared among workers.
  bool* start = nullptr;                // Start gate shared by the benchmark workers.
  size_t errors = 0;                    // Failed operations.
  size_t conflicts = 0;                 // Offset conflicts during concurrent writes.
  size_t successful = 0;                // Operations completed successfully.
  std::vector<double> latencies;        // Latency samples for all operations.
  std::vector<double> read_latencies;   // Read-only latency samples.
  std::vector<double> write_latencies;  // Write-only latency samples.
  uint64_t uid = 0;                     // Expected physical Chunk incarnation.
  void Run() {
    while (!*start) photon::thread_yield();
    std::string input(bytes, static_cast<char>('a' + index % 26)), output;
    for (size_t i = 0; i < count; ++i) {
      const auto begin = Clock::now();
      Result result;
      const bool read = reads || (mixed && i % 2 == 0);
      if (read) {
        const auto offset = dynamic_tail ? *shared_length - bytes : read_offset;
        result = client.Read(id, offset, bytes, output);
        std::string expected(bytes, 's');
        if (dynamic_tail) {
          for (size_t j = 0; j < bytes; ++j)
            if (offset + j >= initial_bytes) expected[j] = 'a';
        }
        if (result.ok() && output != expected) ++errors;
      } else {
        const auto offset = hot ? *shared_length : length;
        result = client.Append(id, uid, offset, input);
        if (result.ok()) {
          if (hot)
            *shared_length = offset + bytes;
          else
            length += bytes;
        }
      }
      if (result.code == Code::kConflict)
        ++conflicts;
      else if (!result.ok())
        ++errors;
      else {
        ++successful;
        const double elapsed = Seconds(begin) * 1e6;
        latencies.push_back(elapsed);
        if (read)
          read_latencies.push_back(elapsed);
        else
          write_latencies.push_back(elapsed);
      }
    }
  }
};
void RunRpc(const std::string& dir, size_t concurrency, size_t count, size_t bytes, const std::string& mode,
            uint64_t chunk_meta_checkpoint_interval, size_t extra_records, size_t initial_bytes, uint64_t read_offset) {
  PhotonFileChunkFS fs(dir);
  const auto& io_events = fs.CaptureRtcEvents();
  Check(fs.Ready());
  MetadataBudget metadata({MetadataOptions::kMaxRecords, 256ULL << 20});
  MemoryLocalKV kv(extra_records + concurrency, &metadata);
  for (size_t i = 0; i < extra_records; ++i) Check(kv.Put(1000000000ULL + i, ChunkState{4090, ChunkStatus::Writable}));
  LocalChunkStore store(kv, fs);
  std::unique_ptr<PhotonChunkMetaCheckpoint> chunk_meta_checkpoint;
  PhotonChunkServer server(store);
  const auto& rpc_events = server.CaptureRtcEvents();
  Check(server.Start());
  const bool one_writer = mode == "one-writer" || mode == "one-writer-tail";
  const bool hot = mode == "hot-read" || mode == "hot-append" || one_writer;
  const bool reads = mode == "read" || mode == "hot-read";
  bool start = false;
  uint64_t shared_length = initial_bytes;
  std::vector<std::unique_ptr<Worker>> workers;
  std::vector<photon::join_handle*> handles;
  for (size_t i = 0; i < concurrency; ++i) {
    auto worker = std::make_unique<Worker>();
    worker->id = hot ? 1 : i + 1;
    worker->length = initial_bytes;
    worker->read_offset = read_offset;
    worker->initial_bytes = initial_bytes;
    worker->dynamic_tail = mode == "one-writer-tail" && i > 0;
    worker->count = count;
    worker->bytes = bytes;
    worker->index = i;
    worker->reads = reads || (one_writer && i > 0);
    worker->mixed = mode == "mixed";
    worker->hot = hot;
    worker->start = &start;
    worker->shared_length = &shared_length;
    Check(worker->client.Connect("127.0.0.1", server.port(), 60000000));
    if (!hot || i == 0) {
      Check(worker->client.Create(worker->id));
      ChunkInfo info;
      Check(worker->client.GetInfo(worker->id, info));
      worker->uid = info.unique_id;
      Check(worker->client.Append(worker->id, worker->uid, 0, std::string(initial_bytes, 's')));
    }
    if (hot && i) worker->uid = workers.front()->uid;
    workers.push_back(std::move(worker));
  }
  for (auto& worker : workers) {
    auto* fiber = photon::thread_create11(&Worker::Run, worker.get());
    if (!fiber) throw std::runtime_error("fiber allocation");
    handles.push_back(photon::thread_enable_join(fiber));
  }
  uint64_t generation = 1;
  MaintenanceScheduler scheduler;
  if (chunk_meta_checkpoint_interval) {
    chunk_meta_checkpoint = std::make_unique<PhotonChunkMetaCheckpoint>(dir, fs.disk_id());
    Check(scheduler.Start({{MaintenanceTask::ChunkMetaCheckpoint, chunk_meta_checkpoint_interval,
                            [&](const std::atomic<bool>&) { return chunk_meta_checkpoint->Dump(kv, generation++); }}}));
  }
  rusage switches_start{};
  getrusage(RUSAGE_SELF, &switches_start);
  const double cpu = Cpu();
  const auto begin = Clock::now();
  start = true;
  for (auto* handle : handles) photon::thread_join(handle);
  const double seconds = Seconds(begin), cpu_seconds = Cpu() - cpu;
  rusage switches_end{};
  getrusage(RUSAGE_SELF, &switches_end);
  ChunkMetaCheckpointInfo chunk_meta_checkpoint_info;
  if (chunk_meta_checkpoint) {
    scheduler.Stop();
    Check(scheduler.LastResult(MaintenanceTask::ChunkMetaCheckpoint));
    Check(PhotonChunkMetaCheckpoint::InspectLatest(dir, fs.disk_id(), chunk_meta_checkpoint_info));
  }
  std::vector<double> latencies, read_latencies, write_latencies;
  size_t errors = 0, conflicts = 0, successful = 0;
  for (auto& worker : workers) {
    errors += worker->errors;
    conflicts += worker->conflicts;
    successful += worker->successful;
    ChunkState state;
    if (!store.Stat(worker->id, state).ok() || state.length != (hot ? shared_length : worker->length)) ++errors;
    latencies.insert(latencies.end(), worker->latencies.begin(), worker->latencies.end());
    read_latencies.insert(read_latencies.end(), worker->read_latencies.begin(), worker->read_latencies.end());
    write_latencies.insert(write_latencies.end(), worker->write_latencies.begin(), worker->write_latencies.end());
    worker->client.Close();
  }
  std::sort(latencies.begin(), latencies.end());
  std::sort(read_latencies.begin(), read_latencies.end());
  std::sort(write_latencies.begin(), write_latencies.end());
  std::cout << "mode,connections,attempts,success,conflicts,errors,bytes,seconds,success_ops_s,MiB_s,p50_us,p99_us,"
               "p999_us,cpu_s,cpu_percent_one_core,maxrss_KiB,chunk_meta_checkpoint_interval_us,extra_records,chunk_"
               "meta_checkpoint_generation,os_voluntary_switches,os_involuntary_switches,initial_bytes,read_offset,"
               "read_success,write_success,read_p99_us,read_p999_us,write_p99_us,write_p999_us\n";
  std::cout << mode << ',' << concurrency << ',' << concurrency * count << ',' << successful << ',' << conflicts << ','
            << errors << ',' << bytes << ',' << seconds << ',' << successful / seconds << ','
            << successful * bytes / seconds / 1048576.0 << ',' << Percentile(latencies, .5) << ','
            << Percentile(latencies, .99) << ',' << Percentile(latencies, .999) << ',' << cpu_seconds << ','
            << cpu_seconds / seconds * 100 << ',' << Rss() << ',' << chunk_meta_checkpoint_interval << ','
            << extra_records << ',' << chunk_meta_checkpoint_info.generation << ','
            << switches_end.ru_nvcsw - switches_start.ru_nvcsw << ','
            << switches_end.ru_nivcsw - switches_start.ru_nivcsw << ',' << initial_bytes << ',' << read_offset << ','
            << read_latencies.size() << ',' << write_latencies.size() << ',' << Percentile(read_latencies, .99) << ','
            << Percentile(read_latencies, .999) << ',' << Percentile(write_latencies, .99) << ','
            << Percentile(write_latencies, .999) << '\n';
  for (const auto& e : rpc_events)
    if (e.tid != static_cast<long>(gettid())) ++errors;
  for (const auto& e : io_events)
    if (e.tid != static_cast<long>(gettid())) ++errors;
  server.Stop();
  if (errors) throw std::runtime_error("benchmark errors / owner mismatch");
}
}  // namespace kytestore::benchmarks::photon_kv
int main(int argc, char** argv) {
  if (argc < 6 || argc > 10) {
    std::cerr << "usage: photon_kv_bench DIRECTORY CONNECTIONS OPS_PER_CONNECTION BYTES MODE "
                 "[CHUNK_META_CHECKPOINT_INTERVAL_US [EXTRA_RECORDS [INITIAL_BYTES [READ_OFFSET]]]]\nMODE: append read "
                 "mixed hot-read hot-append one-writer one-writer-tail; use fresh DIRECTORY\n";
    return 2;
  }
  set_log_output_level(ALOG_ERROR);
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) != 0) return 3;
  int code = 0;
  try {
    const size_t concurrency = std::stoull(argv[2]), count = std::stoull(argv[3]), bytes = std::stoull(argv[4]);
    const std::string mode = argv[5];
    if (!concurrency || concurrency > 256 || !count || count > 1000000 || !bytes || bytes > 1048576 ||
        (mode != "append" && mode != "read" && mode != "mixed" && mode != "hot-read" && mode != "hot-append" &&
         mode != "one-writer" && mode != "one-writer-tail"))
      throw std::runtime_error("invalid arguments");
    const size_t initial_bytes = argc >= 9 ? std::stoull(argv[8]) : bytes;
    const uint64_t read_offset = argc >= 10 ? std::stoull(argv[9]) : 0;
    if (initial_bytes < bytes || initial_bytes > 1048576 || read_offset > initial_bytes - bytes)
      throw std::runtime_error("invalid seed/read range");
    kytestore::benchmarks::photon_kv::RunRpc(argv[1], concurrency, count, bytes, mode,
                                             argc >= 7 ? std::stoull(argv[6]) : 0, argc >= 8 ? std::stoull(argv[7]) : 0,
                                             initial_bytes, read_offset);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}

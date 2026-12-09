#include <fcntl.h>
#include <photon/photon.h>
#include <photon/thread/thread11.h>
#include <sys/resource.h>

#include <chrono>
#include <filesystem>
#include <iostream>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/io_util.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/memory_budget.h"
#include "protocol/metadata_format.h"

namespace kytestore::benchmarks {
class MetadataBenchmark {
 public:
  using Clock = std::chrono::steady_clock;
  static void Check(const kyte::v2::local::Result& r) {
    if (!r.ok()) throw std::runtime_error(std::string(kytestore::client::CodeName(r.code)) + ": " + r.message);
  }
  // A sorted, preexisting directory fixture avoids timing N foreground Creates.
  // The timed merge and each overlapping lifecycle append use production code.
  static void Seed(const std::string& directory, const std::string& disk, size_t count) {
    using namespace kyte::v2::local;
    if (!std::filesystem::create_directory(directory)) throw std::runtime_error("merge needs a new directory");
    MetadataBudget budget({count, 256ULL << 20});
    MemoryLocalKV kv(0, &budget);
    for (size_t id = 0; id < count; ++id) {
      ChunkState state{id, ChunkStatus::Writable, 0, id + 1};
      state.options.capacity = count;
      state.unique_id = id + 1;
      Check(kv.Put(id, state));
    }
    PhotonChunkMetaCheckpoint standalone(directory, disk);
    Check(standalone.Dump(kv, 1, ChunkMetaCheckpointOptions::kMaxBatchRecords));
    const auto path = directory + "/" + ChunkMetaCheckpointFormat::FileName(1);
    IoUtil::Fd body{::open(path.c_str(), O_RDWR | O_DIRECT | O_CLOEXEC)};
    const auto footer_at = off_t(std::filesystem::file_size(path)) - off_t(ChunkMetaCheckpointFormat::kRecordSize);
    const off_t aligned = footer_at / kPageBytes * kPageBytes;
    alignas(kPageBytes) JournalFormat::Block block;
    const auto bytes = ::pread(body.value, block.data(), block.size(), aligned);
    if (bytes != footer_at - aligned + off_t(ChunkMetaCheckpointFormat::kRecordSize))
      throw std::runtime_error("read fixture footer");
    char* footer = block.data() + (footer_at - aligned);
    const uint32_t crc = ~uint32_t(MetadataEncoding::Get(footer + 24, 4));
    const auto anchored = ChunkMetaCheckpointFormat::MakeFooter(count, 1, crc, count, kv.Metadata());
    std::copy(anchored.begin(), anchored.end(), footer);
    Check(IoUtil::WriteDirectTail(body.value, block, bytes, aligned, "seed checkpoint cutoff"));
    Check(IoUtil::Sync(body.value));
    auto write_block = [&](const std::string& name) {
      IoUtil::Fd fd{::open((directory + "/" + name).c_str(), O_WRONLY | O_CREAT | O_EXCL | O_DIRECT | O_CLOEXEC, 0600)};
      Check(IoUtil::WriteDirect(fd.value, block.data(), block.size(), 0, "seed metadata block"));
      Check(IoUtil::Sync(fd.value));
    };
    JournalRecord header;
    header.chunk_journal_sn = count;
    JournalFormat::Encode(block, disk, header);
    write_block("chunk_op_journal");
    ChunkMetaCheckpointHeadFormat::Encode(block, disk, {{count, 1}, {}});
    write_block(ChunkMetaCheckpointHeadFormat::kName);
    IoUtil::Fd dir{::open(directory.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC)};
    Check(IoUtil::Sync(dir.value, true));
  }
  static void Merge(const std::string& directory, size_t count) {
    using namespace kyte::v2::local;
    const std::string disk(32, 'a');
    Seed(directory, disk, count);
    PhotonChunkJournal journal(directory, disk, {}, false);
    Check(journal.Ready());
    MetadataBudget budget({count, 256ULL << 20});
    std::vector<uint64_t> latencies;
    size_t completed_during = 0;
    uint64_t generation = 0, owner_us = 0;
    {
      MemoryLocalKV kv(0, &budget);
      Check(journal.RecoverDirectory(kv, generation));
      PhotonChunkMetaCheckpoint checkpoint(directory, disk);
      checkpoint.BindJournal(journal, kv);
      auto seal = [&](size_t id) {
        ChunkState state;
        Check(kv.Get(id, state));
        state.status = ChunkStatus::Sealed;
        state.seal_time = id + 1;
        Check(journal.Persist(id, state));
        Check(kv.Put(id, state));
      };
      seal(0);
      bool done = false;
      auto fiber = photon::thread_enable_join(photon::thread_create11([&] {
        for (size_t id = 1; !done && id < count; ++id) {
          const auto start = Clock::now();
          seal(id);
          latencies.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count());
          completed_during += !done;
        }
      }));
      auto cpu = [] {
        rusage r{};
        getrusage(RUSAGE_THREAD, &r);
        return uint64_t(r.ru_utime.tv_sec + r.ru_stime.tv_sec) * 1000000 + r.ru_utime.tv_usec + r.ru_stime.tv_usec;
      };
      const auto before = cpu();
      auto result = checkpoint.Dump(kv, 2);
      owner_us = cpu() - before;
      done = true;
      photon::thread_join(fiber);
      Check(result);
    }
    const auto anchor = journal.Anchor();
    if (anchor.base_chunk_journal_sn != count + 1 || anchor.last_chunk_journal_sn != count + 1 + latencies.size())
      throw std::runtime_error("merge chunk_journal_sn interval");
    const auto path = directory + "/" + ChunkMetaCheckpointFormat::FileName(2);
    auto verify = [&](MemoryLocalKV& kv, size_t last_sealed) {
      if (kv.Metadata().records != count) throw std::runtime_error("merge record count");
      for (size_t id = 0; id < count; ++id) {
        const bool sealed = id <= last_sealed;
        ChunkState state;
        Check(kv.Get(id, state));
        if (state.status != (sealed ? ChunkStatus::Sealed : ChunkStatus::Writable) || state.length != id ||
            state.chunk_journal_sn != (sealed ? count + id + 1 : id + 1) || state.seal_time != (sealed ? id + 1 : 0))
          throw std::runtime_error("merge record mismatch");
      }
    };
    {
      MemoryLocalKV kv(0, &budget);
      ChunkMetaCheckpointInfo info;
      Check(PhotonChunkMetaCheckpoint::Load(path, disk, kv, info, &anchor));
      verify(kv, 0);
    }
    {
      MemoryLocalKV kv(0, &budget);
      Check(journal.RecoverDirectory(kv, generation));
      verify(kv, latencies.size());
    }
    std::sort(latencies.begin(), latencies.end());
    const auto& stats = journal.Maintenance();
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    std::cout << "records,snapshot_us,capture_hold_us,owner_cpu_us,overlapping_appends,completed_during,append_p50_us,"
                 "append_p99_us,managed_peak_bytes,maxrss_kib,snapshot_bytes\n"
              << count << ',' << stats.snapshot_us << ',' << stats.barrier_hold_us << ',' << owner_us << ','
              << stats.overlapping_appends << ',' << completed_during << ','
              << (latencies.empty() ? 0 : latencies[latencies.size() / 2]) << ','
              << (latencies.empty() ? 0 : latencies[latencies.size() * 99 / 100]) << ','
              << kytestore::memory::GetBudgetSnapshot().peak << ',' << usage.ru_maxrss << ','
              << std::filesystem::file_size(path) << '\n';
  }
  static void Run(std::string_view mode, const std::string& directory, size_t count) {
    using namespace kyte::v2::local;
    if (mode == "merge") {
      Merge(directory, count);
      return;
    }
    MetadataBudget budget({count, 256ULL << 20});
    MemoryLocalKV kv(0, &budget);
    const std::string disk(32, 'a'), path = directory + "/chunk_meta_checkpoint.1";
    const auto begin = Clock::now();
    if (mode == "write") {
      std::filesystem::create_directories(directory);
      for (uint64_t id = 0; id < count; ++id) {
        ChunkState state{id, ChunkStatus(id % 4), id + 7, id + 1};
        state.options.capacity = count;
        state.unique_id = id + 1;
        Check(kv.Put(id, state));
      }
      PhotonChunkMetaCheckpoint chunk_meta_checkpoint(directory, disk);
      Check(chunk_meta_checkpoint.Dump(kv, 1, 65536));
    } else if (mode == "load") {
      ChunkMetaCheckpointInfo info;
      Check(PhotonChunkMetaCheckpoint::Load(path, disk, kv, info));
      if (info.records != count || info.generation != 1)
        throw std::runtime_error("chunk_meta_checkpoint count/generation");
    } else
      throw std::runtime_error("expected write, load or merge");
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    uint64_t checksum = 0;
    for (uint64_t id = 0; id < count; ++id) {
      ChunkState state;
      Check(kv.Get(id, state));
      if (state.length != id || state.status != ChunkStatus(id % 4) || state.chunk_journal_sn != id + 1)
        throw std::runtime_error("metadata mismatch");
      checksum += state.length;
    }
    const auto m = kv.Metadata();
    const auto memory = kytestore::memory::GetBudgetSnapshot();
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    std::cout << "phase,records,seconds,metadata_bytes,metadata_peak_bytes,managed_peak_bytes,maxrss_kib,chunk_meta_"
                 "checkpoint_bytes,checksum\n"
              << mode << ',' << m.records << ',' << seconds << ',' << m.bytes << ',' << m.peak_bytes << ','
              << memory.peak << ',' << usage.ru_maxrss << ',' << std::filesystem::file_size(path) << ',' << checksum
              << '\n';
  }
};
}  // namespace kytestore::benchmarks
int main(int argc, char** argv) {
  if (argc != 4) {
    std::cerr << "metadata_bench write|load|merge DIRECTORY RECORDS\n";
    return 2;
  }
  int code = 0;
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 2;
  try {
    const auto count = std::stoull(argv[3]);
    if (!count || count > kyte::v2::local::MetadataOptions::kMaxRecords) throw std::runtime_error("record count");
    if (!kytestore::memory::SetBudgetLimit(512ULL << 20)) throw std::runtime_error("global budget");
    kytestore::benchmarks::MetadataBenchmark::Run(argv[1], argv[2], count);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}

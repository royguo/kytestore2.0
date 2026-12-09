#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/fault_injection.h"
#include "transport/photon_chunk.h"
using namespace kyte::v2::local;
namespace fs = std::filesystem;
namespace kytestore::chaos::file {
void Require(bool value, const char* message) {
  if (!value) throw std::runtime_error(message);
}
void Check(const Result& r) {
  if (!r.ok()) throw std::runtime_error(r.message);
}
struct Scenario {
  const char* site;  // Fault injection site exercised by the scenario.
  unsigned op;       // Operation selected for that fault.
};
const Scenario scenarios[] = {{"file.write", 0},
                              {"file.write_complete", 0},
                              {"memory.pages", 7},
                              {"file.read", 1},
                              {"file.seal", 2},
                              {"journal.write", 2},
                              {"journal.sync", 2},
                              {"file.delete", 3},
                              {"file.create", 4},
                              {"file.sync_created", 4},
                              {"meta.put", 4},
                              {"file.trim", 5},
                              {"chunk_meta_checkpoint.begin", 6},
                              {"chunk_meta_checkpoint.finish", 6}};
void Trial(const fs::path& path, uint64_t seed, const Scenario& scenario, std::ofstream& trace,
           uint32_t probability = 650000) {
  fs::create_directory(path);
  const std::string base(3 * kPayloadBytes + 17, 'a'), suffix(2 * kPayloadBytes + 19, 'b');
  std::string expected = base;
  bool trimmed = false;
  Result result;
  uint64_t hits = 0;
  {
    PhotonFileChunkFS disk(path.string());
    Check(disk.Ready());
    PhotonChunkJournal journal(path.string(), disk.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    store.SetCooperativeYield([] { photon::thread_usleep(1); });
    Check(store.Create(1));
    ChunkInfo initial;
    Check(store.GetInfo(1, initial));
    Check(store.Append(1, initial.unique_id, 0, base));
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path.string(), disk.disk_id());
    Check(chunk_meta_checkpoint.Dump(kv, 1));
    PhotonChunkServer server(store);
    Check(server.Start());
    PhotonChunkClient client;
    Check(client.Connect("127.0.0.1", server.port()));
    kytestore_seal_info_t decision{};
    if (scenario.op == 2 || scenario.op == 3 || scenario.op == 5) {
      ChunkInfo info;
      Check(client.GetInfo(1, info));
      decision.final_size = base.size();
      decision.revision = 1;
      decision.seal_time = 123;
      decision.unique_id = info.unique_id;
      if (scenario.op == 5) Check(client.Seal(1, decision));
    }
    // No errors are injected during baseline construction/recovery verification.
    const Code codes[] = {Code::kIoError, Code::kIoTimeout, Code::kNoSpace};
    const auto error = std::string_view(scenario.site) == "memory.pages" ? Code::kOutOfMemory : codes[seed % 3];
    kytestore::fault::Configure(seed, {{scenario.site, probability, 0, 1, error}});
    std::string out;
    switch (scenario.op) {
      case 0:
        expected += suffix;
        result = client.Append(1, initial.unique_id, base.size(), suffix);
        break;
      case 1:
        result = client.Read(1, 0, base.size(), out);
        if (result.ok()) Require(out == base, "read mismatch");
        break;
      case 2:
        result = client.Seal(1, decision);
        break;
      case 3:
        Check(client.Delete(1, initial.unique_id));
        result = store.ReclaimDeleted(1);
        break;
      case 4:
        result = client.Create(2);
        break;
      case 5:
        result = client.Trim(1, decision.unique_id, kPayloadBytes, kPayloadBytes);
        trimmed = result.ok();
        break;
      case 6:
        result = chunk_meta_checkpoint.Dump(kv, 2);
        break;
      case 7: {
        PageBuffer pages;
        result = disk.AcquirePages(4, pages);
        break;
      }
    }
    const auto stats = kytestore::fault::Snapshot();
    for (const auto& s : stats) hits += s.hits;
    kytestore::fault::Reset();
    Require(stats.size() == 1 && stats[0].calls > 0, "fault site was not reached");
    Require(probability != 1000000 || hits == 1, "deterministic fault was not injected");
    Require(kytestore::client::IsValidCode(static_cast<uint64_t>(result.code)), "invalid API code");
    Require(!hits || !result.ok(), "injected failure reported success");
    Require(hits || result.ok(), "unexpected non-injected failure");
    Require(server.GetAdmissionSnapshot().inflight_bytes == 0, "admission leaked");
    client.Close();
    server.Stop();
  }
  // Re-open chunk_meta_checkpoint + journal + physical data, not the previous in-memory map.
  {
    PhotonFileChunkFS disk(path.string());
    Check(disk.Ready());
    PhotonChunkJournal journal(path.string(), disk.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats recovery;
    uint64_t generation = 0;
    Check(RecoverChunks(path.string(), disk.disk_id(), disk, journal, kv, recovery, generation));
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    ChunkState state;
    auto found = kv.Get(1, state);
    if (scenario.op == 3 && result.ok()) {
      Require(found.code == Code::kNotFound, "reclaimed chunk was revived");
      trace << seed << ',' << scenario.site << ',' << scenario.op << ",0," << hits << ",physical_deleted,0\n";
      return;
    }
    Check(found);
    if (state.status == ChunkStatus::Writable || state.status == ChunkStatus::Sealed) {
      Require(state.length <= expected.size(), "recovery invented bytes");
      if (result.ok() && scenario.op != 3) Require(state.length == expected.size(), "clean operation lost data");
      std::string out;
      if (trimmed) {
        const auto read = store.Read(1, kPayloadBytes, kPayloadBytes, out);
        if (read.ok())
          Require(out == std::string(kPayloadBytes, '\0'), "discarded range returned stale data");
        else
          Require(read.code == Code::kCrcFailed && out.empty(), "unexpected discarded range error");
        Check(store.Read(1, 0, kPayloadBytes, out));
        Require(out == expected.substr(0, kPayloadBytes), "Trim changed the prefix");
        Check(store.Read(1, 2 * kPayloadBytes, state.length - 2 * kPayloadBytes, out));
        Require(out == expected.substr(2 * kPayloadBytes), "Trim changed the suffix");
      } else {
        Check(store.Read(1, 0, state.length, out));
        Require(out == expected.substr(0, state.length), "recovered data not a valid attempted prefix");
      }
    } else
      Require(IsBroken(state.status) || (scenario.op == 3 && state.status == ChunkStatus::LogicalDeleted),
              "unexpected state");
    trace << seed << ',' << scenario.site << ',' << scenario.op << ',' << static_cast<unsigned>(result.code) << ','
          << hits << ',' << static_cast<unsigned>(state.status.Summary()) << ',' << state.length << '\n';
    trace.flush();
  }
}
}  // namespace kytestore::chaos::file
#ifndef KYTESTORE_CHAOS_NO_MAIN
#include <unistd.h>

#include <cstdio>
#include <vector>

#include "chunkserver_chaos_server.h"
#ifdef KYTE_HAS_SPDK
namespace kytestore::tests::replica_target {
int Entry(int, char**);
}
namespace kytestore::tests::replica_control {
int Entry(int, char**);
}
#endif
int main(int argc, char** argv) {
  using namespace kytestore::chaos::file;
#ifdef KYTE_HAS_SPDK
  if (argc >= 3 && std::string_view(argv[1]) == "--case") {
    const std::string_view name = argv[2];
    if (name == "replica_control") return kytestore::tests::replica_control::Entry(argc - 2, argv + 2);
    if (name == "replica_target") return kytestore::tests::replica_target::Entry(argc - 2, argv + 2);
    return 2;
  }
#endif
  if (argc > 1 && std::string_view(argv[1]) == "--serve") return kytestore::chaos::ChaosServer::Run(argc, argv);
  if (argc == 1 || std::string_view(argv[1]).starts_with("--")) {
    const auto build = fs::canonical("/proc/self/exe").parent_path().string();
    std::vector<const char*> args{KYTE_CHAOS_PYTHON, KYTE_CHAOS_RUNNER, "chunkserver", "--build-dir", build.c_str()};
    args.insert(args.end(), argv + 1, argv + argc);
    args.push_back(nullptr);
    ::execv(KYTE_CHAOS_PYTHON, const_cast<char* const*>(args.data()));
    std::perror("start ChunkServer chaos runner");
    return 1;
  }
  if (argc != 4) {
    std::cerr << "usage: chunkserver_chaos --help or SEED TRIALS EMPTY_DIRECTORY\n";
    return 2;
  }
  set_log_output_level(ALOG_ERROR);
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO)) return 3;
  int code = 0;
  try {
    const uint64_t seed = std::stoull(argv[1]);
    const auto trials = std::stoull(argv[2]);
    Require(trials > 0 && trials <= 100000, "trial count out of range");
    const fs::path root(argv[3]);
    Require(fs::is_directory(root) && fs::is_empty(root), "empty directory required");
    std::ofstream trace(root / "trace.csv");
    trace << "seed,site,op,code,hits,recovered_state,recovered_size\n";
    std::mt19937_64 rng(seed);
    for (uint64_t i = 0; i < trials; ++i)
      Trial(root / std::to_string(i), rng(), scenarios[rng() % std::size(scenarios)], trace);
    std::cout << "PASS chunkserver chaos seed=" << seed << " trials=" << trials << " trace=" << (root / "trace.csv")
              << '\n';
  } catch (const std::exception& e) {
    kytestore::fault::Reset();
    std::cerr << e.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}

#endif

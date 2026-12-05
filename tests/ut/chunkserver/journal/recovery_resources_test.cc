#include <fcntl.h>
#include <photon/photon.h>
#include <sys/resource.h>
#include <unistd.h>

#include <cassert>
#include <fstream>
#include <iostream>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "common/memory_budget.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::recovery_resources {
using namespace kyte::v2::local;
void Check(const Result& result) {
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    std::abort();
  }
}
std::string ReadFile(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  assert(input);
  return {std::istreambuf_iterator<char>(input), {}};
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  const std::string path = argv[1];
  {
    PhotonFileChunkFS fs(path, {4});
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    for (unsigned id = 1; id <= 50; ++id) {
      Check(store.Create(id));
      Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, "healthy"));
    }
  }
  const auto original = ReadFile(path + "/chunk_op_journal");
  // Exercise constructor/identity allocation boundaries after acquiring the
  // disk lock. Failure must not leave an FD holding ownership indefinitely.
  for (uint64_t headroom = 0; headroom <= 1024; headroom += 16) {
    const auto memory = kytestore::memory::GetBudgetSnapshot();
    assert(kytestore::memory::SetBudgetLimit(memory.used + headroom));
    Code code = Code::kOk;
    try {
      PhotonFileChunkFS attempt(path);
      code = attempt.Ready().code;
    } catch (const std::bad_alloc&) {
      code = Code::kOutOfMemory;
    }
    assert(kytestore::memory::SetBudgetLimit(0));
    assert(code == Code::kOk || code == Code::kOutOfMemory);
    PhotonFileChunkFS retry(path);
    Check(retry.Ready());
  }
  struct rlimit previous {};
  assert(::getrlimit(RLIMIT_NOFILE, &previous) == 0);
  assert(previous.rlim_cur >= 64);
  struct rlimit low = previous;
  low.rlim_cur = 32;
  assert(::setrlimit(RLIMIT_NOFILE, &low) == 0);
  {
    PhotonFileChunkFS fs(path, {4});
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    assert(stats.files == 50 && stats.damaged_files == 0 && fs.GetIoResources().handles.resident == 0);
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    // Actual EMFILE on a cold serving request must not turn good data Broken.
    std::vector<int> occupied;
    occupied.reserve(64);
    for (int fd; (fd = ::open("/dev/null", O_RDONLY | O_CLOEXEC)) >= 0;) occupied.push_back(fd);
    std::string output;
    const auto cold_read = store.Read(1, 0, 7, output);
    const auto cold_append = store.Append(1, kytestore::tests::ObservedUid(store, 1), 7, "more");
    for (int fd : occupied) ::close(fd);
    assert(cold_read.code == Code::kIoError && cold_read.data_io_not_started);
    assert(cold_append.code == Code::kIoError && cold_append.data_io_not_started);
    ChunkInfo info;
    Check(store.GetInfo(1, info));
    assert(info.Status() == 0 && info.length == 7);
    for (unsigned id = 1; id <= 50; ++id) {
      std::string out;
      Check(store.Read(id, 0, 7, out));
      assert(out == "healthy");
    }
    const auto handles = fs.GetIoResources().handles;
    assert(handles.resident == 4 && handles.peak == 4 && handles.evictions == 46);

    assert(journal.LastChunkJournalSn() == 50);
  }
  {
    PhotonFileChunkFS fs(path, {4});
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    std::vector<int> occupied;
    occupied.reserve(64);
    for (int fd; (fd = ::open("/dev/null", O_RDONLY | O_CLOEXEC)) >= 0;) occupied.push_back(fd);
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    const auto result = RecoverChunks(path, fs, journal, kv, stats, generation);
    for (int fd : occupied) ::close(fd);
    assert(!result.ok() && stats.damaged_files == 0 && journal.LastChunkJournalSn() == 50);
  }
  assert(::setrlimit(RLIMIT_NOFILE, &previous) == 0);
  assert(ReadFile(path + "/chunk_op_journal") == original);
  {
    PhotonFileChunkFS fs(path, {4});
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    const auto memory = kytestore::memory::GetBudgetSnapshot();
    assert(kytestore::memory::SetBudgetLimit(memory.used + 512));
    const auto result = RecoverChunks(path, fs, journal, kv, stats, generation);
    assert(kytestore::memory::SetBudgetLimit(0));
    assert(result.code == Code::kOutOfMemory && journal.LastChunkJournalSn() == 50);
  }
  assert(ReadFile(path + "/chunk_op_journal") == original);
  {
    PhotonFileChunkFS fs(path, {4});
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    assert(stats.damaged_files == 0 && stats.files == 50);
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    for (unsigned id = 1; id <= 50; ++id) {
      std::string output;
      Check(store.Read(id, 0, 7, output));
      assert(output == "healthy");
      ChunkInfo info;
      Check(store.GetInfo(id, info));
      assert(info.Status() == 0);
    }
  }
  photon::fini();
  std::cout << "PASS 50 chunks with NOFILE=32 and four cached FDs; actual EMFILE aborts without Broken\n";
  return 0;
}
}  // namespace kytestore::tests::recovery_resources

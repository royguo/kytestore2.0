#include <fcntl.h>
#include <photon/photon.h>
#include <unistd.h>

#include <cassert>
#include <cstring>
#include <iostream>

#include "chunkserver/file_chunk_fs.h"
#include "protocol/chunk_format.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"
namespace kytestore::tests::photon_lifecycle_fs {
using namespace kyte::v2::local;
void Check(const Result& result) {
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    std::abort();
  }
}
Page Data(uint64_t id, uint64_t index, size_t used, char byte) {
  Page page{};
  page[4] = std::byte(used);
  page[5] = std::byte(used >> 8);
  std::memset(page.data() + kHeaderBytes, byte, used);
  ChunkFormat::EncodePage(id, id, index, used, 1234567, page);
  return page;
}
void Test(const std::string& directory) {
  MemoryLocalKV kv;
  auto record = [&kv](uint64_t id, ChunkState state) {
    state.options = {1ULL << 20, false};
    state.unique_id = id;
    Check(kv.Put(id, state));
  };
  {
    PhotonFileChunkFS fs(directory, {});
    Check(fs.Ready());
    assert(fs.GetIoResources().handles.capacity == HandleCacheOptions::kDefaultFileHandles);
    Check(fs.Create(1, {1ULL << 20, false}, 1));
    Check(fs.SyncCreated(1));
    Check(fs.WritePage(1, 0, Data(1, 0, 2048, 'a')));
    record(1, {0, ChunkStatus::Writable, 0, 1});
    Check(fs.Create(2, {1ULL << 20, false}, 2));
    Check(fs.SyncCreated(2));
    Check(fs.WritePage(2, 0, Data(2, 0, 100, 'b')));
    Check(fs.Seal(2, 100, 42, 2));
    record(2, {100, ChunkStatus::Sealed, 42, 2});
    // Valid CRC pages still form an invalid prefix: short old tail + new suffix.
    Check(fs.Create(3, {1ULL << 20, false}, 3));
    Check(fs.SyncCreated(3));
    Check(fs.WritePage(3, 0, Data(3, 0, 100, 'x')));
    Check(fs.WritePage(3, 1, Data(3, 1, 100, 'y')));
    record(3, {0, ChunkStatus::Writable, 0, 3});
    Check(fs.Create(4, {1ULL << 20, false}, 4));
    Check(fs.SyncCreated(4));
    Check(fs.WritePage(4, 0, Data(4, 0, 100, 'd')));
    record(4, {100, ChunkStatus::LogicalDeleted, 0, 4});
    Check(fs.Delete(4));
    // An orphan is deliberately not in the authoritative list.
    Check(fs.Create(5, {1ULL << 20, false}, 5));
    Check(fs.WritePage(5, 0, Data(5, 0, 100, 'o')));
    Check(fs.Create(6, {1ULL << 20, false}, 6));
    Check(fs.SyncCreated(6));
    Check(fs.Seal(6, 0, 43, 6));
    record(6, {0, ChunkStatus::Sealed, 43, 5});
    Check(fs.Create(7, {1ULL << 20, false}, 7));
    Check(fs.SyncCreated(7));
    Check(fs.WritePage(7, 0, Data(7, 0, 100, 't')));
    record(7, {100, ChunkStatus::LogicalDeleted, 0, 6});  // crash after tombstone before unlink
    Check(fs.Create(8, {1ULL << 20, false}, 8));
    Check(fs.SyncCreated(8));
    Check(fs.WritePage(8, 0, Data(8, 0, 100, 'p')));
    Check(fs.Seal(8, 100, 44, 8));
    record(8, {0, ChunkStatus::Writable, 0, 7});  // footer durable, seal journal absent
    Check(fs.Create(9, {1ULL << 20, false}, 9));
    Check(fs.SyncCreated(9));
    Check(fs.WritePage(9, 0, Data(9, 0, 100, 'm')));
    Check(fs.Seal(9, 100, 45, 9));
    record(9, {101, ChunkStatus::Sealed, 45, 8});  // valid footer, metadata mismatch
    Check(fs.Create(10, {1ULL << 20, false}, 10));
    Check(fs.SyncCreated(10));
    Check(fs.Seal(10, 0, 46, 10));
    record(10, {0, ChunkStatus::Writable, 0, 9});  // pending Seal of an empty chunk
    Check(fs.Create(11, {1ULL << 20, false}, 11));
    Check(fs.WritePage(11, 0, Data(11, 0, 100, 'i')));
    Check(fs.WritePage(11, 1, ChunkFormat::MakeFooter(99, 99, 100, 47)));
    record(11, {0, ChunkStatus::Writable, 0, 10});
    Check(fs.Create(12, {1ULL << 20, false}, 12));
    Check(fs.WritePage(12, 0, Data(12, 0, 100, 'j')));
    Check(fs.WritePage(12, 1, ChunkFormat::MakeFooter(12, 12, kPayloadBytes + 1, 48)));
    record(12, {0, ChunkStatus::Writable, 0, 11});
  }
  {
    PhotonFileChunkFS fs(directory);
    Check(fs.Ready());
    RecoveryStats stats;
    Check(fs.Recover(kv, stats));
    assert(stats.files == 9 && stats.damaged_files == 3 && stats.rolled_back_chunks == 0);
    assert(stats.recovered_seals == 2);
    ChunkState state;
    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::Writable && state.length == 2048);
    Check(kv.Get(2, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 100);
    Check(kv.Get(3, state));
    assert(state.status == ChunkStatus::Writable && state.length == 100);
    Check(kv.Get(4, state));
    assert(state.status == ChunkStatus::LogicalDeleted && state.NeedsReclaim());
    assert(kv.Get(5, state).code == Code::kNotFound);
    Check(kv.Get(7, state));
    assert(state.NeedsReclaim() && kv.Metadata().reclaim_pending == 2);
    Check(kv.Get(8, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 100 && state.seal_time == 44);
    Check(kv.Get(9, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    Check(kv.Get(10, state));
    assert(state.status == ChunkStatus::Sealed && state.length == 0 && state.seal_time == 46);
    Check(kv.Get(11, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    Check(kv.Get(12, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    Page page;
    Check(fs.ReadPage(1, 0, page));
    assert(page == Data(1, 0, 2048, 'a'));
    Check(fs.ReadPage(2, 0, page));
    assert(page == Data(2, 0, 100, 'b'));
    LocalChunkStore store(kv, fs);
    std::string output;
    assert(store.Append(8, kytestore::tests::ObservedUid(store, 8), 100, "late").code == Code::kChunkSealed);
    assert(store.Append(10, kytestore::tests::ObservedUid(store, 10), 0, "late").code == Code::kChunkSealed);
    Check(fs.ReadPage(8, 1, page));
    assert(page == ChunkFormat::MakeFooter(8, 8, 100, 44));
    Check(fs.ReadPage(10, 0, page));
    assert(page == ChunkFormat::MakeFooter(10, 10, 0, 46));
    Check(fs.ReadPage(11, 1, page));
    assert(page == ChunkFormat::MakeFooter(99, 99, 100, 47));
    Check(fs.ReadPage(12, 1, page));
    assert(page == ChunkFormat::MakeFooter(12, 12, kPayloadBytes + 1, 48));
    Check(store.Read(3, 0, 100, output));
    assert(output == std::string(100, 'x'));
    assert(store.Read(3, 100, 1, output).code == Code::kReadPastEnd);
    assert(store.Read(5, 0, 1, output).code ==
           Code::kNotFound);  // Authority belongs to the directory, not the handle cache.
    assert(store.Read(7, 0, 1, output).code == Code::kChunkDeleted);
    assert(store.Create(7).code == Code::kBusy);
    Check(fs.ReadPage(7, 0, page));
    assert(page == Data(7, 0, 100, 't'));
    Check(fs.Delete(7));
    assert(fs.ReadPage(7, 0, page).code == Code::kNotFound);
    assert(::access((directory + "/7.chunk").c_str(), F_OK) != 0);
    assert(::access((directory + "/5.chunk").c_str(), F_OK) == 0);  // Preserve unknown orphan evidence.
    // A recovered Writable may continue at its observed length.
    Check(fs.WritePage(1, 0, Data(1, 0, 3000, 'a')));
  }
  // Footer CRC failure affects only its Chunk; no truncation or deletion.
  int fd = ::open((directory + "/2.chunk").c_str(), O_WRONLY);
  assert(fd >= 0);
  char bad = '!';
  assert(::pwrite(fd, &bad, 1, 2 * kPageBytes + 80) == 1);
  assert(::close(fd) == 0);
  {
    PhotonFileChunkFS fs(directory);
    Check(fs.Ready());
    RecoveryStats stats;
    Check(fs.Recover(kv, stats));
    ChunkState state;
    Check(kv.Get(2, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::Writable && state.length == 3000);
  }
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  Test(argv[1]);
  photon::fini();
  std::cout << "PASS durable file lifecycle, footer, authoritative-list recovery\n";
  return 0;
}
}  // namespace kytestore::tests::photon_lifecycle_fs

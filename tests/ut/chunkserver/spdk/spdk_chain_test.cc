#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cstdlib>
#include <iostream>
#include <limits>

#include "chunkserver/spdk_chunk.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::spdk_chain {

using namespace kyte::v2::local;
void Check(const Result& result) {
  if (!result.ok()) {
    std::cerr << "unexpected result: " << static_cast<int>(result.code) << ": " << result.message << '\n';
    std::abort();
  }
}
// Volatile malloc fixture only. Process tests use the real durable journal.
class TestLifecycle : public ChunkLifecycle {
 public:
  uint64_t chunk_journal_sn = 0;
  Result PhysicalDelete(uint64_t, uint64_t) override {
    ++chunk_journal_sn;
    return {};
  }
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++chunk_journal_sn;
    return {};
  }
};
struct ConcurrentAppend {
  uint16_t port;  // Port of the ChunkServer under test.
  char value;     // Byte pattern identifying this caller.
  Result result;  // Result of the competing append.
  void Run() {
    PhotonChunkClient client{RpcRequestSource::Internal};
    Check(client.Connect("127.0.0.1", port));
    result = client.Append(2, kytestore::tests::ObservedUid(client, 2), 0, std::string(16384, value));
  }
};
void Test() {
  PhotonSpdkChunkFS fs;
  const auto& io_events = fs.CaptureRtcEvents();
  Page page{};
  assert(fs.ReadPage(1, 0, page).code == Code::kIoError);
  SpdkChunkOptions invalid;
  invalid.device_bytes = 1;
  assert(fs.Initialize(invalid).code == Code::kInvalidArgument);
  SpdkChunkOptions options;
  options.device_bytes = 32ULL << 20;
  options.chunk_bytes = 2ULL << 20;
  options.memory_mib = 256;
  options.max_inflight_io = 2;
  Check(fs.Initialize(options));
  {
    PageBuffer a, b;
    Check(fs.AcquirePages(1, a));
    Check(fs.AcquirePages(1, b));
    struct Waiting {
      PhotonSpdkChunkFS& fs;  // Storage backend with the limited pool.
      bool entered = false;   // Coroutine entered the wait.
      bool acquired = false;  // Coroutine acquired the requested resource.
      void Run() {
        entered = true;
        PageBuffer loan;
        Check(fs.AcquirePages(1, loan));
        acquired = true;
      }
    } waiting{fs};
    auto* waiter = photon::thread_enable_join(photon::thread_create11(&Waiting::Run, &waiting));
    while (!waiting.entered) photon::thread_yield();
    assert(!waiting.acquired);
    a.Reset();
    b.Reset();
    // The permit has been signalled, but its waiter has not returned yet.
    assert(fs.Close().code == Code::kConflict);
    photon::thread_join(waiter);
    assert(waiting.acquired);
    assert(fs.stats().dma_waits >= 1 && fs.stats().dma_peak == 2);
  }
  assert(fs.Initialize(options).code == Code::kConflict);
  {
    PhotonSpdkChunkFS second;
    assert(second.Initialize(options).code == Code::kConflict);
    Check(second.Close());
  }
  MemoryLocalKV kv;
  RecoveryStats recovery;
  Check(fs.Recover(kv, recovery));
  TestLifecycle lifecycle;
  LocalChunkStore store(kv, fs, fs.LogicalCapacity());
  store.SetLifecycle(&lifecycle);
  PhotonChunkServerOptions rpc;
  // Exercise consecutive device operations and their storage statuses without a rate gate.
  rpc.admission.read.mib_per_second = rpc.admission.write.mib_per_second = 0;
  PhotonChunkServer server(store, rpc);
  const auto& rpc_events = server.CaptureRtcEvents();
  Check(server.Start());
  PhotonChunkClient client{RpcRequestSource::Internal};
  Check(client.Connect("127.0.0.1", server.port()));
  Check(client.Create(1));
  assert(client.Create(1).code == Code::kAlreadyExists);
  // Batched DMA-backed IO, discard, sealing and tombstone reclamation.
  Check(client.Create(7));
  std::string batch_data(1 << 20, 'q');
  const auto before = fs.stats();
  Check(client.Append(7, kytestore::tests::ObservedUid(client, 7), 0, batch_data));
  const auto after = fs.stats();
  assert(after.submissions - before.submissions ==
         5);  // 257 data pages, batched in groups of 64; slot zero stays untouched.
  assert(after.pages - before.pages == 257);
  assert(after.dma_allocations == before.dma_allocations);
  ChunkInfo info;
  Check(client.GetInfo(7, info));
  kytestore_seal_info_t seal{info.length, 1, 123, UINT64_MAX, info.unique_id};
  Check(client.Seal(7, seal));
  const auto allocated = fs.PhysicalUsedBytes();
  const auto logical = kv.Metadata();
  const auto journal_sn = lifecycle.chunk_journal_sn;
  Check(client.Trim(7, info.unique_id, kPayloadBytes, 2 * kPayloadBytes));
  assert(allocated && fs.PhysicalUsedBytes() == allocated && lifecycle.chunk_journal_sn == journal_sn);
  assert(kv.Metadata().logical_used_bytes == logical.logical_used_bytes &&
         kv.Metadata().logical_capacity_bytes == logical.logical_capacity_bytes);
  std::string batch_output;
  for (size_t i = 0; i < 12; ++i)
    assert(client.Read(7, kPayloadBytes, 1, batch_output).code == Code::kCrcFailed && batch_output.empty());

  Check(client.Read(7, 0, kPayloadBytes, batch_output));
  assert(batch_output == std::string(kPayloadBytes, 'q'));
  Check(client.Read(7, 3 * kPayloadBytes, kPayloadBytes, batch_output));
  assert(batch_output == std::string(kPayloadBytes, 'q'));
  Check(client.GetInfo(7, info));
  assert(info.Status() == 1 && info.length == batch_data.size());
  assert(client.Append(7, kytestore::tests::ObservedUid(client, 7), batch_data.size(), "x").code == Code::kChunkSealed);
  Check(client.Delete(7, info.unique_id));
  Check(client.Delete(7, info.unique_id));
  assert(client.Read(7, 0, 1, batch_output).code == Code::kChunkDeleted);
  assert(client.Create(7).code == Code::kBusy);
  Check(store.ReclaimDeleted(7));
  Check(client.Create(7));
  Check(client.GetInfo(7, info));
  assert(info.Status() == 0 && info.length == 0 && !info.seal_time);
  assert(client.Read(7, 0, 1, batch_output).code == Code::kReadPastEnd);
  Check(client.Append(7, kytestore::tests::ObservedUid(client, 7), 0, "new"));
  Check(client.Read(7, 0, 3, batch_output));
  assert(batch_output == "new");
  {
    PageBuffer loan;
    Check(fs.AcquirePages(1, loan));
    assert(fs.Close().code == Code::kConflict);
  }
  std::string expected(2048, 'a');
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, expected));
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), 2048, std::string(2048, 'b')));
  expected += std::string(2048, 'b');
  ChunkState state;
  Check(store.Stat(1, state));
  assert(state.length == 4096);
  std::string more(24000, '\0');
  for (size_t i = 0; i < more.size(); ++i) more[i] = static_cast<char>(i * 17);
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), expected.size(), more));
  expected += more;
  std::string output;
  Check(client.Read(1, 0, expected.size(), output));
  assert(output == expected);
  for (size_t offset = 0; offset < expected.size(); offset += 317) {
    const size_t length = std::min<size_t>(5000, expected.size() - offset);
    Check(client.Read(1, offset, length, output));
    assert(output == expected.substr(offset, length));
  }
  output = "must clear";
  assert(client.Read(1, expected.size(), 1, output).code == Code::kReadPastEnd);
  assert(output.empty());
  assert(client.Read(999, 0, 1, output).code == Code::kNotFound);
  assert(fs.ReadPage(999, 0, page).code == Code::kNotFound);
  assert(fs.WritePage(999, 0, page).code == Code::kNotFound);
  const uint64_t page_limit = options.chunk_bytes / kPageBytes;
  assert(fs.ReadPage(1, page_limit, page).code == Code::kOutOfRange);
  assert(fs.WritePage(1, page_limit, page).code == Code::kOutOfRange);
  assert(fs.ReadPage(1, std::numeric_limits<uint64_t>::max(), page).code == Code::kOutOfRange);

  Check(client.Create(2));
  ConcurrentAppend first{server.port(), 'c', {}}, second{server.port(), 'd', {}};
  auto* a = photon::thread_create11(&ConcurrentAppend::Run, &first);
  auto* b = photon::thread_create11(&ConcurrentAppend::Run, &second);
  auto* ja = photon::thread_enable_join(a);
  auto* jb = photon::thread_enable_join(b);
  photon::thread_join(ja);
  photon::thread_join(jb);
  assert(first.result.ok() != second.result.ok());
  assert((first.result.ok() ? second.result : first.result).code == Code::kOffsetMismatch);
  Check(client.Read(2, 0, 16384, output));
  assert(output == std::string(16384, first.result.ok() ? 'c' : 'd'));
  Check(client.Create(8));
  Check(client.Append(8, kytestore::tests::ObservedUid(client, 8), 0, std::string(16384, 'd')));

  // Inject corruption below LocalChunkStore, preserving the original CRC.
  Check(fs.ReadPage(8, 0, page));
  page[10] ^= std::byte{0x80};
  Check(fs.WritePage(8, 0, page));
  output = "must clear";
  assert(client.Read(8, 0, 100, output).code == Code::kCrcFailed);
  assert(output.empty());
  assert(client.Append(8, kytestore::tests::ObservedUid(client, 8), 16384, "closed").code == Code::kChunkBroken);
  Check(client.Read(1, 0, expected.size(), output));
  assert(output == expected);

  // A thick Create cannot cross the write watermark on this small malloc bdev.
  // A failed Create must not publish a directory entry.
  uint64_t failed_id = 0;
  size_t created = 0;
  for (uint64_t id = 100; id < 132; ++id) {
    const auto result = client.Create(id);
    if (!result.ok()) {
      assert(result.code == Code::kNoSpace);
      failed_id = id;
      break;
    }
    ++created;
  }
  assert(failed_id != 0 && created != 0);
  assert(store.Stat(failed_id, state).code == Code::kNotFound);
  assert(client.Create(failed_id).code == Code::kNoSpace);
  Check(client.Read(1, 0, expected.size(), output));
  assert(output == expected);
  Check(client.Append(1, kytestore::tests::ObservedUid(client, 1), expected.size(), "after-enospc"));
  expected += "after-enospc";
  Check(client.Read(1, 0, expected.size(), output));
  assert(output == expected);

  const long owner = syscall(SYS_gettid);
  size_t read_submit = 0, read_callback = 0, write_submit = 0, write_callback = 0;
  for (const auto& event : io_events) {
    assert(event.tid == owner);
    if (event.stage == "spdk_read_submit") ++read_submit;
    if (event.stage == "spdk_read_callback") ++read_callback;
    if (event.stage == "spdk_write_submit") ++write_submit;
    if (event.stage == "spdk_write_callback") ++write_callback;
  }
  assert(read_submit > 0 && read_submit == read_callback);
  assert(write_submit > 0 && write_submit == write_callback);
  for (const auto& event : rpc_events) assert(event.tid == owner);
  std::cout << "PASS TCP SDK -> ChunkServer -> Blobstore -> SPDK malloc bdev; owner_tid=" << owner
            << " read_submit/callback=" << read_submit << '/' << read_callback
            << " write_submit/callback=" << write_submit << '/' << write_callback << '\n';
  std::cout << "PASS sequenced data pages, ranges, concurrent append, CRC, capacity failure (" << created
            << " additional blobs), singleton guard\n";
  client.Close();
  server.Stop();
  Check(fs.Close());
  Check(fs.Close());
  assert(fs.Initialize(options).code == Code::kConflict);
  assert(fs.Create(1000).code == Code::kIoError);
  assert(fs.ReadPage(1, 0, page).code == Code::kIoError);
  assert(fs.WritePage(1, 0, page).code == Code::kIoError);
  std::cout << "PASS owner-thread callback drain and shutdown; VOLATILE ONLY\n";
}
int Entry(int, char**) {
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) != 0) return 3;
  Test();
  photon::fini();
  return 0;
  return 0;
}
}  // namespace kytestore::tests::spdk_chain

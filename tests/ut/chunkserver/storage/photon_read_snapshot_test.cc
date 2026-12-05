#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <iostream>
#include <map>

#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::photon_read_snapshot {
using namespace kyte::v2::local;
class ReadSnapshotTest {
 public:
  static void Check(const Result& result) {
    if (!result.ok()) {
      std::cerr << result.message << '\n';
      std::abort();
    }
  }
  static inline size_t batch_pages = 1;
  static void Yield() { photon::thread_usleep(1); }
  class GateFS final : public ChunkFS {
   public:
    std::size_t BatchPages() const override { return batch_pages; }
    std::map<std::pair<uint64_t, uint64_t>, Page> pages;
    bool exists = false, read_gate = false, read_entered = false, release_read = false;
    bool write_gate = false, write_entered = false, release_write = false, fail_write = false;
    bool fail_next_read = false;
    std::uint64_t write_gate_index = 1;
    unsigned reads = 0, writes = 0, active_reads = 0, max_reads = 0;
    bool delay_reads = false;
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override {
      exists = true;
      return {};
    }
    Result ReadPage(ChunkObjectKey object, std::uint64_t index, Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      ++reads;
      ++active_reads;
      max_reads = std::max(max_reads, active_reads);
      if (read_gate && !read_entered) {
        read_entered = true;
        while (!release_read) Yield();
      }
      if (delay_reads) photon::thread_usleep(1000);
      --active_reads;
      if (fail_next_read) {
        fail_next_read = false;
        return {Code::kCrcFailed, "injected page damage"};
      }
      page = pages.at({id, index});
      return {};
    }
    Result WritePage(ChunkObjectKey object, std::uint64_t index, const Page& page, IoTrace* = nullptr) override {
      const auto id = object.id;
      ++writes;
      pages[{id, index}] = page;
      if (write_gate && index == write_gate_index) {
        write_entered = true;
        while (!release_write) Yield();
        if (fail_write) return {Code::kIoError, "injected write error"};
      }
      return {};
    }
  };
  struct Operation {
    LocalChunkStore* store;  // Store receiving the test operation.
    bool append;             // Select append rather than read.
    std::uint64_t offset;    // Logical byte offset.
    std::string input;       // Owned bytes for the write.
    std::size_t size;        // Requested byte count.
    Result result;           // Final status of the operation.
    std::string output;      // Bytes returned by the read.
    bool done = false;       // Coroutine has completed.
    void Run() {
      result = append ? store->Append(1, kytestore::tests::ObservedUid(*store, 1), offset, input)
                      : store->Read(1, offset, size, output);
      done = true;
    }
  };
  static photon::join_handle* Start(Operation& op) {
    return photon::thread_enable_join(photon::thread_create11(&Operation::Run, &op));
  }
  static void Wait(const bool& flag) {
    unsigned attempts = 0;
    while (!flag && ++attempts < 100000) Yield();
    assert(flag);
  }
  static void SnapshotDuringWrite() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2048, 'a')));
    fs.write_gate = true;
    Operation writer{&store, true, 2048, std::string(8192, 'b'), 0};
    auto* w = Start(writer);
    Wait(fs.write_entered);
    // Disk page zero has already become a full page. Reader must use the old
    // committed 2048-byte tail, without waiting for paused writer page one.
    Operation reader{&store, false, 0, {}, 2048};
    auto* r = Start(reader);
    Wait(reader.done);
    Check(reader.result);
    assert(reader.output == std::string(2048, 'a') && !writer.done);
    std::string output;
    assert(store.Read(1, 2048, 1, output).code == Code::kReadPastEnd);
    fs.release_write = true;
    photon::thread_join(w);
    photon::thread_join(r);
    Check(writer.result);
    Check(store.Read(1, 0, 10240, output));
    assert(output == std::string(2048, 'a') + std::string(8192, 'b'));
  }
  static void ExistingTailRead() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2048, 'a')));
    fs.read_gate = true;
    const auto initial_writes = fs.writes;
    Operation old_reader{&store, false, 0, {}, 2048};
    auto* old = Start(old_reader);
    Wait(fs.read_entered);
    Operation writer{&store, true, 2048, std::string(1000, 'b'), 0};
    auto* w = Start(writer);
    photon::thread_usleep(1000);
    assert(!writer.done && fs.writes == initial_writes);
    auto pending = store.GetIoResources().tail_wait;
    assert(pending.depth == 1 && pending.bytes == kPageBytes && pending.oldest_us > 0);
    // New reader uses published old tail while writer waits for pre-existing IO.
    Operation fresh_reader{&store, false, 0, {}, 2048};
    auto* fresh = Start(fresh_reader);
    Wait(fresh_reader.done);
    Check(fresh_reader.result);
    assert(fresh_reader.output == std::string(2048, 'a'));
    assert(!writer.done);
    fs.release_read = true;
    photon::thread_join(old);
    photon::thread_join(fresh);
    photon::thread_join(w);
    Check(old_reader.result);
    Check(writer.result);
    assert(old_reader.output == std::string(2048, 'a'));
    pending = store.GetIoResources().tail_wait;
    assert(!pending.depth && !pending.oldest_us && pending.peak == 1);
  }
  static void FailedTailReadStopsWaitingWriter() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2048, 'a')));
    const auto original = fs.pages.at({1, 0});
    const auto initial_writes = fs.writes;
    fs.read_gate = true;
    Operation reader{&store, false, 0, {}, 2048};
    auto* r = Start(reader);
    Wait(fs.read_entered);
    Operation writer{&store, true, 2048, std::string(1000, 'b'), 0};
    auto* w = Start(writer);
    // Writer's own tail load completes while the pre-existing reader stays in IO.
    // The only following writer yield is its tail-read drain, after publishing
    // pending_tails; this makes the fault timing deterministic rather than a race.
    unsigned attempts = 0;
    while (fs.reads < 2 && ++attempts < 100000) Yield();
    assert(fs.reads == 2 && !writer.done && fs.writes == initial_writes);
    Operation new_reader{&store, false, 0, {}, 2048};
    auto* n = Start(new_reader);
    Wait(new_reader.done);
    Check(new_reader.result);
    assert(new_reader.output == std::string(2048, 'a'));
    assert(fs.reads == 2 && !writer.done);  // new reader used the pending immutable tail
    fs.fail_next_read = true;
    fs.release_read = true;
    photon::thread_join(r);
    photon::thread_join(w);
    photon::thread_join(n);
    assert(reader.result.code == Code::kCrcFailed && reader.output.empty());
    assert(writer.result.code == Code::kChunkBroken);
    assert(!store.GetIoResources().tail_wait.depth);
    assert(fs.writes == initial_writes && fs.pages.at({1, 0}) == original);
    std::string output = "stale";
    Check(store.Read(1, 0, 1, output));
    assert(output == "a");
    assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), 2048, "x").code == Code::kChunkBroken);
    assert(fs.reads == 3 && fs.writes == initial_writes);
  }
  static void EvictTailDuringWrite() {
    GateFS fs;
    LocalChunkStore store(fs, kPageBytes);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Create(2));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "old"));
    fs.write_gate = true;
    fs.write_gate_index = 0;
    Operation writer{&store, true, 3, "new", 0};
    auto* w = Start(writer);
    Wait(fs.write_entered);
    fs.write_gate = false;
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "other"));
    assert(store.CachedTailBytes() == kPageBytes);
    const auto reads = fs.reads;
    std::string out;
    Check(store.Read(1, 0, 3, out));
    assert(out == "old" && fs.reads == reads && !writer.done);
    fs.release_write = true;
    photon::thread_join(w);
    Check(writer.result);
    Check(store.Read(1, 0, 6, out));
    assert(out == "oldnew");
    Check(store.Read(2, 0, 5, out));
    assert(out == "other");
    assert(store.CachedTailBytes() == kPageBytes);
  }
  static void PinTailBeforePrefix() {
    GateFS fs;
    LocalChunkStore store(fs, 4096);
    store.SetCooperativeYield(&Yield);
    const std::string initial(kPayloadBytes + 100, 'a');
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, initial));
    fs.read_gate = true;
    Operation reader{&store, false, 0, {}, initial.size()};
    auto* r = Start(reader);
    Wait(fs.read_entered);
    // Reader's first physical IO is a historical full page; its old tail must
    // already have been copied before this yield, even after writer publishes.
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), initial.size(), std::string(1000, 'b')));
    fs.release_read = true;
    photon::thread_join(r);
    Check(reader.result);
    assert(reader.output == initial);
  }
  static void FenceDuringWrite() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes + 100, 'a')));
    fs.write_gate = true;
    fs.write_gate_index = 1;
    Operation writer{&store, true, kPayloadBytes + 100, std::string(1000, 'b'), 0};
    auto* w = Start(writer);
    Wait(fs.write_entered);
    fs.fail_next_read = true;
    std::string output;
    assert(store.Read(1, 0, 1, output).code == Code::kCrcFailed);
    fs.release_write = true;
    photon::thread_join(w);
    assert(writer.result.code == Code::kOutcomeUnknown && writer.result.cause == Code::kChunkBroken);
    Check(store.Read(1, 0, 1, output));
    assert(output == "a");
  }
  static void WriterLoadingDoesNotGateReader() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2048, 'a')));
    fs.read_gate = true;
    Operation writer{&store, true, 2048, std::string(1000, 'b'), 0};
    auto* w = Start(writer);
    Wait(fs.read_entered);
    Operation reader{&store, false, 0, {}, 2048};
    auto* r = Start(reader);
    Wait(reader.done);
    Check(reader.result);
    assert(reader.output == std::string(2048, 'a') && !writer.done);
    fs.release_read = true;
    photon::thread_join(w);
    photon::thread_join(r);
    Check(writer.result);
  }
  static void PublishedReaderSurvivesFailedWrite() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes + 100, 'a')));
    fs.read_gate = true;
    Operation reader{&store, false, 0, {}, kPayloadBytes};
    auto* r = Start(reader);
    Wait(fs.read_entered);
    fs.write_gate = true;
    fs.write_gate_index = 1;
    fs.fail_write = true;
    Operation writer{&store, true, kPayloadBytes + 100, std::string(1000, 'b'), 0};
    auto* w = Start(writer);
    Wait(fs.write_entered);
    fs.release_write = true;
    photon::thread_join(w);
    assert(writer.result.code == Code::kOutcomeUnknown && writer.result.cause == Code::kIoError);
    fs.release_read = true;
    photon::thread_join(r);
    Check(reader.result);
    assert(reader.output == std::string(kPayloadBytes, 'a'));
  }
  static void StaleReaderFencePreservesLength() {
    GateFS fs;
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetCooperativeYield(&Yield);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes + 100, 'a')));
    fs.read_gate = true;
    Operation reader{&store, false, 0, {}, kPayloadBytes};
    auto* r = Start(reader);
    Wait(fs.read_entered);
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), kPayloadBytes + 100, std::string(1000, 'b')));
    fs.fail_next_read = true;
    fs.release_read = true;
    photon::thread_join(r);
    assert(reader.result.code == Code::kCrcFailed);
    ChunkState state;
    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::BrokenReadOnly && state.length == kPayloadBytes + 1100);
  }
  static void ConcurrentRpcReads() {
    GateFS fs;
    LocalChunkStore store(fs, 0);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(2 * kPayloadBytes, 'z')));
    fs.delay_reads = true;
    PhotonChunkServer server(store);
    Check(server.Start());
    struct Reader {
      std::uint16_t port;  // Loopback port for the test reader.
      void Run() {
        PhotonChunkClient client;
        Check(client.Connect("127.0.0.1", port));
        std::string output;
        Check(client.Read(1, 0, kPayloadBytes, output));
        assert(output == std::string(kPayloadBytes, 'z'));
      }
    } reader{server.port()};
    photon::join_handle* joins[16];
    for (auto& join : joins) join = photon::thread_enable_join(photon::thread_create11(&Reader::Run, &reader));
    for (auto* join : joins) photon::thread_join(join);
    assert(fs.max_reads > 1);
    server.Stop();
  }
  static int Run() {
    assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
    for (auto n : {1, 4}) {
      batch_pages = n;
      SnapshotDuringWrite();
      ExistingTailRead();
      FailedTailReadStopsWaitingWriter();
      PinTailBeforePrefix();
      FenceDuringWrite();
      EvictTailDuringWrite();
      WriterLoadingDoesNotGateReader();
      PublishedReaderSurvivesFailedWrite();
      StaleReaderFencePreservesLength();
      ConcurrentRpcReads();
    }
    photon::fini();
    std::cout << "PASS concurrent readers, write does not gate reads, tail pinning, old-read draining, fence\n";
    return 0;
  }
};
int Entry(int, char**) { return ReadSnapshotTest::Run(); }
}  // namespace kytestore::tests::photon_read_snapshot

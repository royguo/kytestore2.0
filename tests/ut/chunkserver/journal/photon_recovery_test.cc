#include <fcntl.h>
#include <photon/photon.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cassert>
#include <cstring>
#include <iostream>

#include "chunkserver/file_chunk_fs.h"
#include "common/fault_injection.h"
#include "protocol/chunk_header.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"
namespace kytestore::tests::photon_recovery {

using namespace kyte::v2::local;
void Check(const Result& result) {
  if (!result.ok()) {
    std::cerr << result.message << '\n';
    std::abort();
  }
}
void Mutate(const std::string& path, off_t offset) {
  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  assert(fd >= 0);
  const char bad = '\x7f';
  assert(::pwrite(fd, &bad, 1, offset) == 1);
  assert(::close(fd) == 0);
}
std::string FileBytes(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  assert(fd >= 0);
  std::string bytes;
  char buffer[4096];
  ssize_t n;
  while ((n = ::read(fd, buffer, sizeof(buffer))) > 0) bytes.append(buffer, n);
  assert(n == 0 && ::close(fd) == 0);
  return bytes;
}
void WriteFixture(const std::string& path, const std::string& bytes) {
  const int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
  assert(fd >= 0);
  assert(::write(fd, bytes.data(), bytes.size()) == static_cast<ssize_t>(bytes.size()));
  assert(::close(fd) == 0);
}
void TestRecoveryScan(const std::string& directory, const std::string& original) {
  WriteFixture(directory + "/10.chunk", "");  // Lost header after a published Create.
  auto bytes = [](const Page& page) { return std::string(reinterpret_cast<const char*>(page.data()), page.size()); };
  const ChunkCreateProfile opts{1ULL << 20, false};
  auto header = [&](uint64_t id, uint64_t uid) {
    Page page;
    ChunkHeader{id, uid, 123, opts}.Encode(page);
    return bytes(page);
  };
  WriteFixture(directory + "/15.chunk", header(15, 2));
  WriteFixture(directory + "/16.chunk", header(15, 2));
  WriteFixture(directory + "/17.chunk", header(17, 1));
  auto corrupt_header = header(18, 2);
  corrupt_header.back() ^= 1;
  WriteFixture(directory + "/18.chunk", corrupt_header);
  Page first_page{};
  ChunkFormat::EncodePage(11, 2, 0, kPayloadBytes, 1234567, first_page);
  const auto torn = header(11, 2) + bytes(first_page) + "torn";
  WriteFixture(directory + "/11.chunk", torn);
  WriteFixture(directory + "/12.chunk", header(12, 2) + std::string(kPageBytes, '\0'));
  WriteFixture(directory + "/13.chunk", header(13, 2) + original.substr(kPageBytes));
  Page malformed{};
  malformed.back() = std::byte{'x'};
  ChunkFormat::EncodePage(14, 2, 0, 1, 1234567, malformed);
  WriteFixture(directory + "/14.chunk", header(14, 2) + bytes(malformed));
  Page earlier{}, later{};
  ChunkFormat::EncodePage(19, 2, 0, kPayloadBytes, 200, earlier);
  ChunkFormat::EncodePage(19, 2, 1, 1, 100, later);
  WriteFixture(directory + "/19.chunk", header(19, 2) + bytes(earlier) + bytes(later));
  // First read probes pages 0 and 1. Catch the inversion in the next IO.
  for (uint64_t id : {20, 21, 22, 23}) {
    std::string data = header(id, 2);
    for (unsigned i = 0; i < 4; ++i) {
      Page page{};
      const uint64_t sn = id == 20   ? (i < 2 ? 100 : 99)
                          : id == 21 ? (i < 3 ? 77 : 78)
                          : id == 22 ? (i == 1 ? 80 : 79)
                                     : 0;
      ChunkFormat::EncodePage(id, 2, i, kPayloadBytes, sn, page);
      data += bytes(page);
    }
    WriteFixture(directory + "/" + std::to_string(id) + ".chunk", data);
  }
  PhotonFileChunkFS fs(directory);
  const auto& io_events = fs.CaptureRtcEvents();
  Check(fs.Ready());
  MemoryLocalKV kv;
  ChunkState empty;
  empty.options = {1ULL << 20, false};
  empty.unique_id = 2;
  auto previous = empty;
  Page raw;
  std::memcpy(raw.data(), original.data(), raw.size());
  ChunkHeader persisted;
  assert(ChunkHeader::Decode(raw, persisted));
  previous.options = persisted.options;
  previous.unique_id = persisted.unique_id;
  previous.length = 999999;
  Check(kv.Put(1, previous));  // stale snapshot length is just a hint
  previous.length = 123;
  Check(kv.Put(90, previous));  // file missing from disk
  previous.length = 9;
  previous.status = ChunkStatus::BrokenNotAvailable;
  Check(kv.Put(3, previous));
  for (auto id : {10, 11, 12, 13, 14}) Check(kv.Put(id, empty));
  empty.unique_id = 2;
  for (auto id : {15, 16, 17, 18, 19, 20, 21, 23}) Check(kv.Put(id, empty));
  auto checkpoint = empty;
  checkpoint.length = 3 * kPayloadBytes;
  Check(kv.Put(22, checkpoint));
  RecoveryStats stats;
  Check(fs.Recover(kv, stats));
  assert(stats.files >= 1 && stats.missing_files == 1);

  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.length == 4096 && state.status == ChunkStatus::Writable);
  Check(kv.Get(10, state));
  assert(state.length == 0 && state.status == ChunkStatus::BrokenNotAvailable);
  Check(kv.Get(12, state));
  assert(!state.length && state.status == ChunkStatus::Writable);
  Check(kv.Get(21, state));
  assert(state.length == 4 * kPayloadBytes && state.status == ChunkStatus::Writable);
  for (auto id : {19, 20, 22, 23}) {
    Check(kv.Get(id, state));
    assert(state.status == ChunkStatus::BrokenReadOnly);
  }
  for (auto id : {16, 17, 18}) {
    Check(kv.Get(id, state));
    assert(state.status == ChunkStatus::BrokenNotAvailable);
  }
  Check(kv.Get(15, state));
  assert(state.status == ChunkStatus::Writable && !state.length);
  Check(kv.Get(11, state));
  assert(state.status == ChunkStatus::BrokenReadOnly);
  assert(FileBytes(directory + "/11.chunk") == torn);
  Check(kv.Get(13, state));
  assert(state.length == 2 * kPayloadBytes && state.status == ChunkStatus::BrokenReadOnly);
  Check(kv.Get(90, state));
  assert(state.length == 123 && state.status == ChunkStatus::BrokenNotAvailable);
  Check(kv.Get(14, state));
  assert(state.length == kPayloadBytes && state.status == ChunkStatus::BrokenReadOnly);
  Page page{};
  Check(fs.ReadPage(1, 0, page));
  LocalChunkStore store(kv, fs);
  ChunkInfo info;
  Check(store.GetInfo(11, info));
  assert(info.Status() == uint32_t(ChunkStatus::BrokenReadOnly));
  std::string missing_suffix;
  Check(store.Read(11, 0, 1, missing_suffix));
  assert(missing_suffix == std::string(1, '\0'));
  Check(store.GetInfo(90, info));
  assert(info.Status() == uint32_t(ChunkStatus::BrokenNotAvailable));
  Check(store.GetInfo(3, info));
  assert(info.recovery_flags == kytestore::client::kRecovered);
  assert(stats.rolled_back_chunks == 1);
  for (const auto& e : io_events) assert(e.stage.find("prefix") == std::string::npos);
  Check(store.Append(12, kytestore::tests::ObservedUid(store, 12), 0, "resume"));
  std::string output;
  Check(store.Read(12, 0, 6, output));
  assert(output == "resume");
  // Fast recovery does not validate a short historical prefix; normal read does.
  assert(store.Read(13, 0, 1, output).code == Code::kCrcFailed);
  output = "stale";
  Check(store.Read(1, 0, 1, output));
  assert(output == "a");
  assert(FileBytes(directory + "/1.chunk") == original);
  // Fresh directory stream on repeated startup scan, never shared dup offset.
  assert(fs.Recover(kv, stats).code == Code::kConflict);
}
void Test(const std::string& directory) {
  const ChunkHeader example{701, 5, 1234567, {1U << 20, false, kytestore::ReplicaType::EcAw, 8, 0x0123456789abcdefULL}};
  Page page;
  example.Encode(page);
  const auto* encoded = reinterpret_cast<const char*>(page.data());
  assert(MetadataEncoding::Get(encoded + 4092, 4) == 0x8d97a079U);
  ChunkHeader decoded;
  assert(ChunkHeader::Decode(page, decoded) && decoded.options == example.options);
  for (const auto offset : {8, 12, 24, 32, 60}) {
    example.Encode(page);
    page[offset] = std::byte{0xff};
    if (offset == 24 || offset == 32) ChunkFormat::Put64(page, offset, 0);
    MetadataEncoding::Put(reinterpret_cast<char*>(page.data()) + 4092, Crc32c({encoded, 4092}), 4);
    assert(!ChunkHeader::Decode(page, decoded));  // Invalid fields even with a valid CRC.
  }
  // Unrecognized header hints remain inspectable without altering the physical identity.
  example.Encode(page);
  MetadataEncoding::Put(reinterpret_cast<char*>(page.data()) + 48, 65535, 2);
  MetadataEncoding::Put(reinterpret_cast<char*>(page.data()) + 50, 1234, 2);
  assert(!ChunkHeader::Decode(page, decoded));
  MetadataEncoding::Put(reinterpret_cast<char*>(page.data()) + 4092, Crc32c({encoded, 4092}), 4);
  assert(ChunkHeader::Decode(page, decoded) && uint16_t(decoded.options.replica_type) == 65535 &&
         decoded.options.ec_shard_index == 1234 && decoded.options.SameStorage(example.options));
  page.fill(std::byte{});
  constexpr uint64_t write_seq_sn = 0x0102030405060708ULL;
  ChunkFormat::EncodePage(701, 5, 1, kPayloadBytes, write_seq_sn, page);
  assert(MetadataEncoding::Get(encoded + 6) == write_seq_sn);
  assert(MetadataEncoding::Get(encoded, 4) == 0xb0f03deaU);
  const std::string first(2048, 'a'), second(2048, 'b');
  std::string disk_id;
  uint64_t first_upper = 0;
  const auto unpublished = directory + "/disk.conf.tmp";
  WriteFixture(unpublished, std::string(kPageBytes, 'x'));
  {
    PhotonFileChunkFS fs(directory);
    const auto& io_events = fs.CaptureRtcEvents();
    Check(fs.Ready());
    disk_id = fs.disk_id();
    assert(disk_id.size() == 32);
    std::string decoded_id, decoded_node;
    assert(DiskIdentityFormat::Decode(FileBytes(directory + "/disk.conf"), decoded_id, decoded_node, first_upper));
    assert(decoded_id == disk_id && first_upper == kytestore::SystemUtil::ProcessStartUnixNanos() +
                                                       ChunkStoreOptions::kWriteSeqReservationSize - 1);
    assert(::access(unpublished.c_str(), F_OK) != 0);
    PhotonFileChunkFS competing(directory);
    assert(!competing.Ready().ok());
    assert(!competing.Create(99).ok());
    LocalChunkStore store(fs, kPageBytes);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, first));
    Page page{};
    Check(fs.ReadPage(1, 0, page));
    assert(ChunkFormat::WriteSeqSn(page) == kytestore::SystemUtil::ProcessStartUnixNanos());
    assert(std::string(reinterpret_cast<const char*>(page.data()) + kHeaderBytes, 2048) == first);
    for (size_t i = kHeaderBytes + 2048; i < kPageBytes; ++i) assert(page[i] == std::byte{0});
    uint32_t stored_crc = 0;
    for (size_t i = 0; i < 4; ++i) stored_crc |= std::to_integer<uint32_t>(page[i]) << (8 * i);
    ChunkState identity;
    Check(store.Stat(1, identity));
    assert(stored_crc == ChunkFormat::PageCrc(page, 1, identity.unique_id, 0));
    assert(page[4] == std::byte{0} && page[5] == std::byte{8});
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, second));
    assert(store.CachedTailBytes() == kPageBytes);
    // Eviction discards only a clean copy; append reloads the physical tail.
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 2048, second));
    assert(store.CachedTailBytes() == kPageBytes);
    Check(fs.ReadPage(1, 1, page));
    assert(page[4] == std::byte{kPageBytes - kPayloadBytes} && page[5] == std::byte{0});
    ChunkState state;
    Check(store.Stat(1, state));
    assert(state.length == 4096 && state.status == ChunkStatus::Writable);
    std::string out;
    Check(store.Read(1, 0, 4096, out));
    assert(out == first + second);
    // Chunk 2 was evicted. Padding corruption must be detected on reload,
    // close the chunk in this process and leave unrelated chunks available.
    Mutate(directory + "/2.chunk", kPageBytes + 3000);
    out = "stale";
    assert(store.Read(2, 0, 1, out).code == Code::kCrcFailed && out.empty());
    assert(store.Append(2, kytestore::tests::ObservedUid(store, 2), 2048, "x").code == Code::kChunkBroken);
    Check(store.Read(1, 0, 4096, out));
    assert(out == first + second);
    for (const auto& event : io_events) {
      assert(event.tid == ::syscall(SYS_gettid));
      assert(event.stage.find("sync") == std::string::npos);
    }
    assert(!io_events.empty());
    assert(::access((directory + "/1.meta").c_str(), F_OK) != 0);
    assert(::access((directory + "/1.meta.tmp").c_str(), F_OK) != 0);
    assert(::access((directory + "/2.meta").c_str(), F_OK) != 0);
  }
  const auto original = FileBytes(directory + "/1.chunk");
  // An old sidecar is inert data, not a recovery input, and must not be deleted.
  const std::string old_meta = directory + "/1.meta";
  const int fd = ::open(old_meta.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  assert(fd >= 0 && ::write(fd, "untouched", 9) == 9 && ::close(fd) == 0);
  {
    PhotonFileChunkFS fs(directory);
    Check(fs.Ready());
    assert(fs.disk_id() == disk_id);
    LocalChunkStore store(fs, 0);
    std::string out = "stale";
    ChunkState state;
    assert(store.Stat(1, state).code == Code::kNotFound);
    assert(store.Read(1, 0, 4096, out).code == Code::kNotFound && out.empty());
    assert(store.Append(1, 1, 4096, "retry").code == Code::kNotFound);
    assert(store.Create(1).code == Code::kAlreadyExists);
    // Restart loses even fencing state, but does NOT reopen the affected file.
    assert(store.Read(2, 0, 1, out).code == Code::kNotFound);
    assert(store.Create(2).code == Code::kAlreadyExists);
    Check(store.Create(3));
    Check(store.Append(3, kytestore::tests::ObservedUid(store, 3), 0, "new chunk"));
    Page after_restart;
    Check(fs.ReadPage(3, 0, after_restart));
    assert(ChunkFormat::WriteSeqSn(after_restart) > first_upper);
    Check(store.Read(3, 0, 9, out));
    assert(out == "new chunk");
  }
  assert(FileBytes(directory + "/1.chunk") == original);
  assert(FileBytes(old_meta) == "untouched");
  TestRecoveryScan(directory, original);
  // Corrupt only the reservation, leaving the layout tag and UUID intact.
  Mutate(directory + "/disk.conf", DiskIdentityFormat::kPrefix.size() + 32);
  {
    PhotonFileChunkFS fs(directory);
    assert(fs.Ready().code == Code::kCorruption);
    assert(!fs.Create(7).ok());
  }
  assert(::unlink((directory + "/disk.conf").c_str()) == 0);
  WriteFixture(directory + "/disk.conf", "KYTE-DISK-CHUNK-6\n" + std::string(32, 'a') + "\n");
  {
    PhotonFileChunkFS incompatible(directory);
    assert(incompatible.Ready().code == Code::kCorruption);
  }
  assert(::unlink((directory + "/disk.conf").c_str()) == 0);
  WriteFixture(unpublished, "unpublished");
  {
    PhotonFileChunkFS fs(directory);
    assert(fs.Ready().code == Code::kCorruption);
    assert(FileBytes(unpublished) == "unpublished");
    assert(!fs.Create(7).ok());
  }
}
#ifdef KYTE_ENABLE_FAULT_INJECTION
void TestRecheckWithDamagedTail(const std::string& parent) {
  const auto path = parent + "/damaged-tail";
  assert(::mkdir(path.c_str(), 0700) == 0);
  {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    Check(store.Create(1));
    Check(store.Append(1, ObservedUid(store, 1), 0, std::string(kPayloadBytes + 1, 'a')));
  }
  // The first startup times out before validating any bytes. The retry can read the first page
  // but finds a real checksum error on the second, so it cannot lift the journaled read bound.
  Mutate(path + "/1.chunk", 2 * kPageBytes + kHeaderBytes);
  for (int boot = 0; boot < 2; ++boot) {
    PhotonFileChunkFS fs(path);
    Check(fs.Ready());
    PhotonChunkJournal journal(path, fs.disk_id());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    if (!boot) fault::Configure(1, {{"file.recovery_read", 1000000, 0, 3, Code::kIoTimeout}});
    Check(RecoverChunks(path, fs, journal, kv, stats, generation));
    fault::Reset();
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    ChunkState state;
    if (!boot) {
      Check(kv.Get(1, state));
      assert(stats.deferred_chunks == 1 && state.recheck_pending && state.read_limit == 0);
      Check(store.RetryRecovery(1));
    }
    Check(kv.Get(1, state));
    assert(state.status == ChunkStatus::BrokenReadOnly && !state.recheck_pending);
    assert(state.damage && (state.damage->reasons & PageChecksum) && state.damage->pages[0].first == 1);
    assert(state.read_limit == 0 && state.ReadableEnd() == 0 && journal.LastChunkJournalSn() == 3);
    std::string bytes;
    assert(store.Read(1, 0, 1, bytes).code == Code::kReadPastEnd && bytes.empty());
  }
}
#endif
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  Test(argv[1]);
#ifdef KYTE_ENABLE_FAULT_INJECTION
  TestRecheckWithDamagedTail(argv[1]);
#endif
  photon::fini();
  std::cout << "PASS volatile state, tail eviction, CRC fail-stop, owner thread, disk ownership, fenced recovery "
               "candidates\n";
  return 0;
}
}  // namespace kytestore::tests::photon_recovery

#include <algorithm>
#include <stdexcept>

#include "files.h"

namespace kytestore_rocksdb::test {
// Link-time C ABI stubs exercise the production file classes without a disk or a timing-dependent retry.
struct Trace {
  kytestore_status_t append_status = KYTESTORE_OK;  // Inject a rejected or unconfirmed append.
  bool wrong_offset = false;                        // Return a malformed successful receipt.
  size_t reject_batch = 0;                          // One-based batch to reject before admission. Zero accepts all.
  int appends = 0;                                  // Actual append calls reaching the ABI.
  int syncs = 0;                                    // Includes the authoritative EOF lookup on writer open.
  int closes = 0;                                   // Count confirmed writer closes.
  std::vector<size_t> batches;                      // Descriptor counts submitted in order.
};
static Trace trace;
static void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

extern "C" kytestore_blob_status_t __wrap_kytestore_blob_open(kytestore_blob_client_t*, kytestore_blob_id_t, uint32_t,
                                                              kytestore_blob_handle_t** handle) {
  *handle = reinterpret_cast<kytestore_blob_handle_t*>(&trace);
  return {};
}
extern "C" void __wrap_kytestore_blob_handle_release(kytestore_blob_handle_t*) {}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_sync(kytestore_blob_handle_t*, uint64_t* end) {
  ++trace.syncs;
  *end = 0;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_close(kytestore_blob_handle_t*) {
  ++trace.closes;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t*, const void*,
                                                                             size_t size,
                                                                             kytestore_blob_append_result_t* receipt,
                                                                             uint32_t, kytestore_blob_completion_t) {
  ++trace.appends;
  *receipt = {trace.wrong_offset ? 1u : 0u, size};
  return {trace.append_status, trace.append_status == KYTESTORE_OK ? KYTESTORE_OK : KYTESTORE_IO_TIMEOUT};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_stat(kytestore_blob_client_t*, kytestore_blob_id_t,
                                                              kytestore_blob_stat_t* stat) {
  stat->used_size_bytes = 256;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_pread_with_timeout(kytestore_blob_handle_t*, uint64_t offset,
                                                                            void* buffer, size_t len, size_t* done,
                                                                            uint32_t, kytestore_blob_completion_t) {
  *done = 0;
  if (offset > 256) return {KYTESTORE_OUT_OF_RANGE, {}};
  if (offset == 13) return {KYTESTORE_CRC_FAILED, {}};
  *done = std::min<uint64_t>(len, 256 - offset);
  std::fill_n(static_cast<char*>(buffer), *done, 'R');
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_multipread_with_timeout(kytestore_blob_handle_t* h,
                                                                                 kytestore_blob_read_range_t* ranges,
                                                                                 size_t count, uint32_t timeout,
                                                                                 kytestore_blob_completion_t cb) {
  trace.batches.push_back(count);
  if (trace.batches.size() == trace.reject_batch) return {KYTESTORE_INVALID_ARGUMENT, {}};
  kytestore_blob_status_t overall{};
  for (size_t i = 0; i < count; ++i) {
    auto& r = ranges[i];
    r.status = __wrap_kytestore_blob_pread_with_timeout(h, r.offset, r.buffer, r.length, &r.bytes_read, timeout, cb);
    if (!overall.code && r.status.code) overall = r.status;
  }
  return overall;
}

static void WriterFailures() {
  for (bool malformed : {false, true}) {
    trace = {};
    Catalog catalog;
    std::unique_ptr<rocksdb::FSWritableFile> writer;
    Require(OpenWriter(catalog, {1, 1}, {}, &writer).ok(), "open");
    trace.wrong_offset = malformed;
    trace.append_status = malformed ? KYTESTORE_OK : KYTESTORE_OUTCOME_UNKNOWN;
    auto s = writer->Append("record", {}, nullptr);
    Require(malformed ? s.IsCorruption() : s.IsIOError(), "receipt failure");
    Require(!writer->Append("record", {}, nullptr).ok() && !writer->Flush({}, nullptr).ok() &&
                !writer->Sync({}, nullptr).ok() && !writer->Close({}, nullptr).ok(),
            "poisoned writer");
    Require(trace.appends == 1 && trace.syncs == 1 && trace.closes == 0, "ambiguous record replayed or published");
  }
}

static void ReaderBoundaries() {
  trace = {};
  Catalog catalog;
  std::unique_ptr<rocksdb::FSRandomAccessFile> reader;
  Require(OpenRandom(catalog, {1, 2}, &reader).ok(), "open reader");
  std::vector<rocksdb::FSReadRequest> req(130);
  std::vector<char> data(req.size(), 'X');
  for (size_t i = 0; i < req.size(); ++i) {
    req[i].offset = i;
    req[i].len = 1;
    req[i].scratch = &data[i];
  }
  req[129].offset = 300;
  Require(reader->MultiRead(req.data(), req.size(), {}, nullptr).ok(), "batched read");
  Require(trace.batches == std::vector<size_t>{128, 2}, "batch split");
  Require(req[13].status.IsCorruption() && req[13].result.empty(), "failed range");
  Require(req[129].status.ok() && req[129].result.empty(), "read beyond EOF");
  Require(req[128].status.ok() && req[128].result.ToString() == "R", "successful neighbouring range");
  trace.batches.clear();
  trace.reject_batch = 2;
  std::fill(data.begin(), data.end(), 'X');
  Require(reader->MultiRead(req.data(), req.size(), {}, nullptr).ok(), "late rejection hid completed reads");
  Require(trace.batches == std::vector<size_t>{128, 2}, "unexpected retry of rejected batch");
  Require(req[13].status.IsCorruption() && req[13].result.empty(), "lost earlier checksum error");
  Require(req[127].status.ok() && req[127].result.ToString() == "R", "lost earlier successful read");
  for (size_t i : {128, 129}) {
    Require(req[i].status.IsInvalidArgument() && req[i].result.empty() && data[i] == 'X', "stale rejected range");
  }
  trace.batches.clear();
  trace.reject_batch = 1;
  Require(reader->MultiRead(req.data(), 1, {}, nullptr).IsInvalidArgument(), "admission failure");

  std::unique_ptr<rocksdb::FSSequentialFile> sequence;
  Require(OpenSequential(catalog, {1, 2}, &sequence).ok(), "open sequential reader");
  Require(sequence->Skip(UINT64_MAX).ok(), "skip past EOF");
  rocksdb::Slice result;
  Require(sequence->Read(1, {}, &result, data.data(), nullptr).ok() && result.empty(), "skip stops at EOF");
}
}  // namespace kytestore_rocksdb::test

int main() {
  kytestore_rocksdb::test::WriterFailures();
  kytestore_rocksdb::test::ReaderBoundaries();
}

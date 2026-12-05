#include <array>
#include <cassert>
#include <future>

#include "../blob_peer_fixture.h"

namespace kytestore::tests::blob_io_fault {
using blob_peer::BlobPeers;
using blob_peer::Fault;
using namespace std::chrono_literals;

class Callback final : public BlobCompletion {
 public:
  void Done(Status status) noexcept override {
    // A second delivery fails the test even if it arrives after the waiter returned.
    assert(calls.fetch_add(1) == 0);
    completed_.set_value(std::move(status));
  }
  Status Wait() {
    auto result = completed_.get_future();
    assert(result.wait_for(10s) == std::future_status::ready);
    return result.get();
  }
  std::atomic<unsigned> calls{0};

 private:
  std::promise<Status> completed_;
};

static BlobHandle Open(Sdk& sdk, BlobPeers& peers, BlobOpenMode mode) {
  const auto address = peers.RootAddress();
  SdkOptions options{address};
  options.request_timeout_ms = 2000;
  options.write_timeout_ms = 3000;
  assert(sdk.Initialize(options).ok());
  BlobHandle handle;
  assert(sdk.OpenBlob(BlobPeers::kId, mode, handle).ok());
  return handle;
}

static void LostReceiptCancelsQueuedAppends() {
  const std::string payload(8192, 'a');
  std::promise<void> received, release;
  auto arrived = received.get_future();
  auto resume = release.get_future().share();
  BlobPeers peers(Fault::Healthy, payload, [&](size_t disk) {
    if (!disk) return true;
    received.set_value();
    assert(resume.wait_for(10s) == std::future_status::ready);
    return false;
  });
  Callback first, second, third, invalid;
  Sdk sdk;
  auto writer = Open(sdk, peers, BlobOpenMode::Append);
  std::array<BlobAppendResult, 3> range{};
  assert(writer.AppendAsync(payload, range[0], first).ok());
  assert(arrived.wait_for(10s) == std::future_status::ready);
  assert(writer.AppendAsync("queued one", range[1], second).ok());
  assert(writer.AppendAsync("queued two", range[2], third).ok());
  size_t bytes = 99;
  assert(writer.PReadAsync(0, nullptr, 1, bytes, invalid).code == KYTESTORE_INVALID_ARGUMENT);
  assert(bytes == 0 && invalid.calls == 0);
  release.set_value();
  const auto ambiguous = first.Wait();
  assert(ambiguous.code == KYTESTORE_OUTCOME_UNKNOWN);
  for (auto* callback : {&second, &third}) {
    const auto dependent = callback->Wait();
    assert(dependent.code == KYTESTORE_CANCELLED && dependent.cause_code == ambiguous.code);
  }
  for (const auto& r : range) assert(r.offset == UINT64_MAX && r.length == 0);
  uint64_t end = 99;
  assert(writer.Sync(end).code == KYTESTORE_OUTCOME_UNKNOWN && end == 0);
  const auto retry = writer.Append(payload, range[0]);
  assert(retry.code == ambiguous.code && retry.cause_code == ambiguous.cause_code);
  assert(range[0].offset == UINT64_MAX && range[0].length == 0);
  assert(peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1 && peers.ReadMapRequests() == 1);
  assert(first.calls == 1 && second.calls == 1 && third.calls == 1 && invalid.calls == 0);
}

static void ExplicitRejectionAndPartialSuccess() {
  for (const auto fault : {Fault::RejectedWrite, Fault::MixedWriteRejection, Fault::CorruptWriteReceipt}) {
    const std::string payload(8192, 'b');
    BlobPeers peers(fault, payload);
    Callback done;
    Sdk sdk;
    auto writer = Open(sdk, peers, BlobOpenMode::Append);
    BlobAppendResult r{11, 12};
    assert(writer.AppendAsync(payload, r, done).ok());
    const auto failure = done.Wait();
    assert(r.offset == UINT64_MAX && !r.length && done.calls == 1);
    peers.Recover();
    if (fault == Fault::RejectedWrite) {
      assert(failure.code == KYTESTORE_BUSY);
      assert(writer.Append(payload, r).ok() && r.offset == 0 && r.length == payload.size());
      assert(peers.AppendCalls(0) == 2 && peers.AppendCalls(1) == 2);
    } else {
      assert(failure.code == KYTESTORE_OUTCOME_UNKNOWN);
      assert(failure.cause_code == (fault == Fault::CorruptWriteReceipt ? KYTESTORE_CRC_FAILED : KYTESTORE_BUSY));
      const auto retry = writer.Append(payload, r);
      assert(retry.code == failure.code && retry.cause_code == failure.cause_code);
      assert(r.offset == UINT64_MAX && !r.length && peers.AppendCalls(0) == 1 && peers.AppendCalls(1) == 1);
    }
  }
}

static void ScatterReadAcrossMapRefresh() {
  std::string data(8192, '\0');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i % 127);
  for (auto fault : {Fault::MultiReadCrc, Fault::MultiReadNewMap}) {
    BlobPeers peers(fault, data);
    Callback done, rejected;
    Sdk sdk;
    auto reader = Open(sdk, peers, BlobOpenMode::ReadOnly);
    const bool replace = fault == Fault::MultiReadNewMap;
    const uint64_t start = replace ? KYTESTORE_BLOB_MAX_CAPACITY_BYTES : 0;
    char byte = 0;
    size_t got = 0;
    assert(reader.PRead(start + 7, &byte, 1, got).ok() && got == 1 && byte == data[7]);
    assert(reader.PReadAsync(UINT64_MAX, &byte, 1, got, rejected).code == KYTESTORE_OFFSET_OVERFLOW);
    assert(!got && rejected.calls == 0);
    std::array<std::array<char, 18>, 3> buffers;
    for (auto& buffer : buffers) buffer.fill('#');
    const std::array<size_t, 3> offsets{4112, 4096, 4080};
    std::array<BlobReadRange, 3> ranges{};
    for (size_t i = 0; i < ranges.size(); ++i) ranges[i] = {start + offsets[i], buffers[i].data() + 1, 16};
    const auto before = peers.ReadMapRequests();
    assert(reader.MultiPReadAsync(ranges.data(), ranges.size(), done).ok());
    const auto result = done.Wait();
    assert(result.code == (replace ? KYTESTORE_OK : KYTESTORE_CRC_FAILED));
    assert(peers.Hits() > 0 && peers.ReadMapRequests() == before + 1);
    for (size_t i = 0; i < ranges.size(); ++i) {
      assert(buffers[i].front() == '#' && buffers[i].back() == '#');
      if (!replace && i == 1) {
        assert(ranges[i].status.code == KYTESTORE_CRC_FAILED && ranges[i].bytes_read == 0);
        continue;
      }
      auto expected = data.substr(offsets[i], 16);
      if (replace)
        for (auto& b : expected) b ^= 0x55;
      assert(ranges[i].status.code == KYTESTORE_OK && ranges[i].bytes_read == expected.size());
      assert(std::string_view(buffers[i].data() + 1, 16) == expected);
    }
    assert(reader.Close().ok() && done.calls == 1 && rejected.calls == 0);
  }
}
int Entry(int, char**) {
  LostReceiptCancelsQueuedAppends();
  ExplicitRejectionAndPartialSuccess();
  ScatterReadAcrossMapRefresh();
  return 0;
}
}  // namespace kytestore::tests::blob_io_fault

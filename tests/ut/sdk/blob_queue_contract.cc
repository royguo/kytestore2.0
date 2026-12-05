#include <cassert>

#include "ut/common/blob_assertions.h"

namespace kytestore::tests::blob_queue_contract {
using namespace std::chrono_literals;
using blob_assertions::Completion;
class Gate final : public BlobCompletion {
 public:
  void Done(Status result) noexcept override {
    assert(result.ok());
    entered_.set_value();
    assert(release_.get_future().wait_for(10s) == std::future_status::ready);
  }
  void Wait() { assert(entered_.get_future().wait_for(5s) == std::future_status::ready); }
  void Release() { release_.set_value(); }

 private:
  std::promise<void> entered_, release_;
};
static uint64_t Batched(Sdk& sdk, std::string op) {
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok());
  const auto key = "kytestore_sdk_blob_batched_requests_total{operation=\"" + op + "\"} ";
  auto i = metrics.find(key);
  assert(i != metrics.npos);
  return std::stoull(metrics.substr(i + key.size()));
}
void Run(Sdk& sdk) {
  const auto base_write = Batched(sdk, "append"), base_read = Batched(sdk, "pread");
  BlobId id{};
  assert(sdk.CreateBlob({128, ReplicaType::Replica, "batch-boundaries", {}, 2}, id).ok());
  BlobHandle writer;
  assert(sdk.OpenBlob(id, BlobOpenMode::Append, writer).ok());
  BlobAppendResult marker{}, expired{}, dependent{};
  Gate block;
  assert(writer.AppendAsync({}, marker, block).ok());
  block.Wait();
  Completion timeout, cancel;
  assert(writer.AppendAsync("x", expired, timeout, 2).ok());
  assert(writer.AppendAsync("y", dependent, cancel, 3000).ok());
  // Keep the owner occupied until the first queued deadline has expired.
  std::this_thread::sleep_for(12ms);
  block.Release();
  assert(timeout.Wait().code == KYTESTORE_DEADLINE_EXCEEDED);
  auto downstream = cancel.Wait();
  assert(downstream.code == KYTESTORE_CANCELLED && downstream.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(expired.offset == UINT64_MAX && dependent.offset == UINT64_MAX);
  BlobAppendResult first{};
  assert(writer.Append(":", first).ok() && first.offset == 0);
  constexpr std::string_view data = "01234567";
  std::array<Completion, data.size()> writes;
  std::array<BlobAppendResult, data.size()> ranges{};
  Gate write_gate;
  assert(writer.AppendAsync({}, marker, write_gate).ok());
  write_gate.Wait();
  for (size_t i = 0; i < data.size(); ++i) assert(writer.AppendAsync(data.substr(i, 1), ranges[i], writes[i]).ok());
  write_gate.Release();
  for (size_t i = 0; i < data.size(); ++i) {
    assert(writes[i].Wait().ok() && ranges[i].offset == i + 1 && ranges[i].length == 1);
  }
  assert(writer.Close().ok() && Batched(sdk, "append") >= base_write + data.size());
  BlobHandle reader;
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader).ok());
  Gate read_gate;
  size_t zero = 99;
  assert(reader.PReadAsync(0, nullptr, 0, zero, read_gate).ok());
  read_gate.Wait();
  std::array<Completion, data.size()> reads;
  std::array<char, data.size() + 1> bytes{};
  std::array<size_t, data.size()> got{};
  Completion rejected;
  size_t bad_count = 87;
  bytes.back() = '#';
  for (size_t i = 0; i < data.size(); ++i) assert(reader.PReadAsync(i + 1, &bytes[i], 1, got[i], reads[i]).ok());
  assert(reader.PReadAsync(99, &bytes.back(), 1, bad_count, rejected).ok());
  read_gate.Release();
  for (size_t i = 0; i < data.size(); ++i) assert(reads[i].Wait().ok() && got[i] == 1 && bytes[i] == data[i]);
  assert(!zero && rejected.Wait().code == KYTESTORE_OUT_OF_RANGE && !bad_count && bytes.back() == '#');
  assert(Batched(sdk, "pread") >= base_read + data.size());
  assert(reader.Close().ok() && sdk.DeleteBlob(id).ok());
}
}  // namespace kytestore::tests::blob_queue_contract

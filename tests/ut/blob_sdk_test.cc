#include "kytestore/sdk.h"
#include "../../src/sdk/blob_completion.h"
#include <cassert>
#include <string>
#include <thread>
#include <type_traits>

namespace kytestore::tests::blob_sdk {
class Recorder final : public BlobCompletion {
 public:
  void Done(Status) noexcept override { ++count; }
  size_t count = 0;
};

void CompletionSemantics() {
  using blob::CompletionWait;
  std::thread backend;
  const auto final = CompletionWait::Run({}, [&](kytestore_blob_completion_t done) {
    backend = std::thread([done] {
      done.done(done.context, {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT});
    });
    return kytestore_blob_status_t{};
  });
  backend.join();
  assert(final.code == KYTESTORE_OUTCOME_UNKNOWN && final.cause_code == KYTESTORE_IO_TIMEOUT);

  kytestore_blob_completion_t pending{};
  struct Observation {
    unsigned calls = 0;
    kytestore_blob_status_t status{};
  } observed;
  const kytestore_blob_completion_t callback{[](void* ptr, kytestore_blob_status_t status) {
    auto& result = *static_cast<Observation*>(ptr);
    result.status = status;
    ++result.calls;
  }, &observed};
  auto admitted = CompletionWait::Run(callback, [&](kytestore_blob_completion_t done) {
    pending = done;
    return kytestore_blob_status_t{};
  });
  assert(admitted.code == KYTESTORE_OK && observed.calls == 0);
  pending.done(pending.context, {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_TIMEOUT});
  assert(observed.calls == 1 && observed.status.code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(observed.status.cause_code == KYTESTORE_IO_TIMEOUT);
  const auto inline_result = CompletionWait::Run(callback, [](kytestore_blob_completion_t done) {
    done.done(done.context, {KYTESTORE_CRC_FAILED, KYTESTORE_OK});
    return kytestore_blob_status_t{};
  });
  assert(inline_result.code == KYTESTORE_OK && observed.calls == 2);
  assert(observed.status.code == KYTESTORE_CRC_FAILED && observed.status.cause_code == KYTESTORE_OK);
  const auto reject = [](kytestore_blob_completion_t) {
    return kytestore_blob_status_t{KYTESTORE_BUSY, KYTESTORE_OK};
  };
  assert(CompletionWait::Run({}, reject).code == KYTESTORE_BUSY);
  assert(CompletionWait::Run(callback, reject).code == KYTESTORE_BUSY && observed.calls == 2);
}

void BlobNames() {
  Sdk sdk;
  const BlobId original{1, 2};
  BlobId found = original;
  assert(sdk.LookupBlobId("log/current", found).code == KYTESTORE_CLOSED);
  assert(!found.high && !found.low);
  assert(sdk.RenameBlob(original, "log/current", "log/old").code == KYTESTORE_CLOSED);
  assert(sdk.Initialize({"meta-1:1200,127.0.0.1:1"}).ok());

  const std::string long_name(KYTESTORE_BLOB_NAME_MAX_BYTES + 1, 'x');
  const std::string_view longest(long_name.data(), KYTESTORE_BLOB_NAME_MAX_BYTES);
  const std::string_view with_nul("a\0b", 3);
  BlobCreateOptions options{4096, ReplicaType::Replica3, longest};
  assert(sdk.CreateBlob(options, found).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.LookupBlobId(longest, found).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.RenameBlob(original, "log/current", longest).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.HardLinkBlob(original, longest).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.UnlinkBlob(original, longest).code == KYTESTORE_UNSUPPORTED);
  BlobNamePage page{{"previous"}, true};
  assert(sdk.ListBlobNames(original, page.names.back(), 1, page).code == KYTESTORE_UNSUPPORTED);
  assert(page.names.empty() && !page.has_more);
  assert(sdk.ListBlobNames(original, {}, KYTESTORE_BLOB_NAME_PAGE_MAX, page).code == KYTESTORE_UNSUPPORTED);
  for (auto limit : {0u, 257u, UINT32_MAX}) {
    assert(sdk.ListBlobNames(original, {}, limit, page).code == KYTESTORE_INVALID_ARGUMENT);
  }
  for (auto invalid : {std::string_view{}, std::string_view(long_name), with_nul}) {
    options.blob_name = invalid;
    found = original;
    assert(sdk.CreateBlob(options, found).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!found.high && !found.low);
    found = original;
    assert(sdk.LookupBlobId(invalid, found).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!found.high && !found.low);
    assert(sdk.RenameBlob(original, invalid, "log/old").code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.RenameBlob(original, "log/current", invalid).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.HardLinkBlob(original, invalid).code == KYTESTORE_INVALID_ARGUMENT);
    assert(sdk.UnlinkBlob(original, invalid).code == KYTESTORE_INVALID_ARGUMENT);
    if (!invalid.empty())
      assert(sdk.ListBlobNames(original, invalid, 1, page).code == KYTESTORE_INVALID_ARGUMENT);
  }
  assert(sdk.RenameBlob({}, "log/current", "log/old").code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.RenameBlob(original, "log/current", "log/current").code == KYTESTORE_UNSUPPORTED);
  BlobStat stat{};
  stat.first_valid_offset = stat.used_size_bytes = stat.link_count = 4;
  assert(sdk.StatBlob(original, stat).code == KYTESTORE_UNSUPPORTED);
  assert(!stat.first_valid_offset && !stat.used_size_bytes && !stat.link_count);
}

void BlobIds() {
  static_assert(sizeof(BlobId) == 16);
  std::string text;
  BlobId id{};
  assert(FormatBlobId({1, 42}, text).ok() && text == "0000000000000001000000000000002a");
  assert(ParseBlobId(text, id).ok() && id.high == 1 && id.low == 42);
  assert(FormatBlobId({UINT64_MAX, UINT64_MAX}, text).ok() && text == std::string(32, 'f'));
  assert(ParseBlobId(text, id).ok() && id.high == UINT64_MAX && id.low == UINT64_MAX);
  for (auto invalid : {"", "1", "00000000000000000000000000000001", "00000000000000010000000000000000",
                       "0000000000000001000000000000000A", "00000000000000010000000000000010f"}) {
    id = {3, 4};
    assert(ParseBlobId(invalid, id).code == KYTESTORE_INVALID_ARGUMENT && !id.high && !id.low);
  }
  for (auto invalid : {BlobId{0, 1}, BlobId{1, 0}}) {
    text = "old";
    assert(FormatBlobId(invalid, text).code == KYTESTORE_INVALID_ARGUMENT && text.empty());
  }
}

int Entry(int, char**) {
  static_assert(!std::is_copy_constructible_v<BlobHandle>);
  static_assert(std::is_nothrow_move_constructible_v<BlobHandle>);
  static_assert(std::is_same_v<decltype(&BlobHandle::Append),
                               Status (BlobHandle::*)(std::string_view, BlobAppendResult&)>);
  static_assert(std::is_same_v<decltype(&BlobHandle::AppendAsync),
                               Status (BlobHandle::*)(std::string_view, BlobAppendResult&, BlobCompletion&)>);
  static_assert(std::is_same_v<decltype(&Sdk::CreateBlob), Status (Sdk::*)(const BlobCreateOptions&, BlobId&) const>);
  static_assert(SdkOptions{}.request_timeout_ms == 30000);
  Sdk sdk;
  BlobCreateOptions options;
  options.capacity_bytes = 128ull << 20;
  options.blob_name = "logs/test";
  assert(options.replica_type == ReplicaType::Replica3);
  BlobId created{3, 4};
  BlobHandle handle;
  BlobStat stat{};
  BlobAppendResult append{12, 4};
  const BlobId id{1, 2};
  Recorder done;
  assert(sdk.StatBlob(id, stat).code == KYTESTORE_CLOSED);
  assert(sdk.TruncateBlob(id, 0).code == KYTESTORE_CLOSED);
  assert(sdk.Initialize({}).code == KYTESTORE_INVALID_ARGUMENT);
  for (auto bad : {"example", ":80", "bad:0", "bad:65536", "ok:80,", "a:80,,b:90", "bad host:42"})
    assert(sdk.Initialize({bad}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.Initialize({std::string_view("a:123\0,b:456", 12)}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.Initialize({"meta-1:1200,127.0.0.1:1"}).ok());
  assert(sdk.Initialize({"127.0.0.1:2"}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.CreateBlob(options, created).code == KYTESTORE_UNSUPPORTED);
  assert(!created.high && !created.low);
  assert(sdk.OpenBlob(id, BlobOpenMode::Append, handle).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.StatBlob(id, stat).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.TruncateBlob(id, 0).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.TruncateBlob(id, 17).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.TruncateBlob(id, UINT64_MAX).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.DeleteBlob(id).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.CreateBlob({0, ReplicaType::Replica3, "logs/test"}, created).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, handle).code == KYTESTORE_UNSUPPORTED);
  assert(sdk.StatBlob({}, stat).code == KYTESTORE_INVALID_ARGUMENT);
  assert(sdk.TruncateBlob({}, 17).code == KYTESTORE_INVALID_ARGUMENT);
  uint64_t first = 88;
  assert(sdk.FTruncateBlob(id, UINT64_MAX, first).code == KYTESTORE_UNSUPPORTED && first == 0);
  for (auto partial : {BlobId{0, 2}, BlobId{1, 0}}) {
    first = 88;
    assert(sdk.FTruncateBlob(partial, 0, first).code == KYTESTORE_INVALID_ARGUMENT && first == 0);
    assert(sdk.DeleteBlob(partial).code == KYTESTORE_INVALID_ARGUMENT);
  }
  uint64_t synced_end = 12;
  assert(handle.Sync(synced_end).code == KYTESTORE_CLOSED && synced_end == 0);
  assert(handle.Append("data", append).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0);
  append = {24, 8};
  assert(handle.AppendAsync("data", append, done).code == KYTESTORE_CLOSED);
  assert(append.offset == UINT64_MAX && append.length == 0 && done.count == 0);
  char byte = 'x';
  size_t count = 1;
  assert(handle.PRead(0, &byte, 1, count).code == KYTESTORE_CLOSED && count == 0 && byte == 'x');
  assert(handle.PReadAsync(0, &byte, 1, count, done).code == KYTESTORE_CLOSED);
  assert(done.count == 0);
  assert(handle.Close().ok());
  assert(handle.Close().ok());
  CompletionSemantics();
  BlobNames();
  BlobIds();
  return 0;
}
}  // namespace kytestore::tests::blob_sdk

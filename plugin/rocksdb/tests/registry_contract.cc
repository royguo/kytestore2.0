#include <algorithm>
#include <deque>
#include <optional>
#include <stdexcept>

#include "catalog.h"

namespace kytestore_rocksdb::test {
struct Reply {
  uint16_t id = 0;                           // Zero represents an empty page.
  std::string name;                          // Display name of the single returned row.
  bool deleted = false;                      // Also return retired IDs to lookup.
  kytestore_status_t status = KYTESTORE_OK;  // Error injected into this registry read.
};
static std::deque<Reply> reads;
static std::optional<kytestore_status_t> create;
static uint16_t expected_id;
static std::string expected_name;

static void Require(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_client_init_with_io_options(kytestore_blob_sdk_options_t,
                                                                                     kytestore_blob_io_options_t,
                                                                                     kytestore_blob_client_t**) {
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_namespace_list(kytestore_blob_client_t*, uint16_t after,
                                                                        uint32_t limit, kytestore_namespace_t* entries,
                                                                        uint32_t* count, uint8_t* more) {
  Require(!reads.empty() && after + 1 == expected_id && limit == 1, "unexpected registry scan");
  auto reply = reads.front();
  reads.pop_front();
  *count = reply.id ? 1 : 0;
  *more = 0;
  entries[0] = {};
  entries[0].id = reply.id;
  entries[0].soft_deleted = reply.deleted;
  std::copy(reply.name.begin(), reply.name.end(), entries[0].name);
  return {reply.status, KYTESTORE_OK};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_namespace_create(kytestore_blob_client_t*, uint16_t id,
                                                                          kytestore_blob_string_view_t name,
                                                                          kytestore_blob_string_view_t description) {
  Require(create && id == expected_id && std::string_view(name.data, name.size) == expected_name && !description.size,
          "unexpected registration");
  const auto status = *create;
  create.reset();
  return {status, KYTESTORE_OK};
}

static void Check(uint16_t id, std::string name, std::deque<Reply> replies, std::optional<kytestore_status_t> creation,
                  rocksdb::Status::Code expected, bool provision = true) {
  expected_id = id;
  expected_name = name;
  reads = std::move(replies);
  create = creation;
  Catalog catalog;
  auto result = catalog.Connect({"127.0.0.1:1", "db", 3, id, name}, provision);
  if (result.code() != expected) throw std::runtime_error("unexpected registry result: " + result.ToString());
  Require(reads.empty() && !create, "missing registry operation");
}
static void Run() {
  using S = rocksdb::Status;
  const Reply registered{42, "orders"};
  const Reply other_name{42, "renamed"};
  const Reply successor{43, "another"};
  const Reply offline{0, {}, false, KYTESTORE_UNAVAILABLE};
  Check(0, {}, {}, {}, S::kOk);
  Check(1, "default", {}, {}, S::kOk);
  Check(1, "orders", {}, {}, S::kInvalidArgument);
  Check(42, std::string("a\0b", 3), {}, {}, S::kInvalidArgument);
  Check(42, std::string(KYTESTORE_NAMESPACE_NAME_MAX + 1, 'n'), {}, {}, S::kInvalidArgument);
  Check(UINT16_MAX, "last", {{UINT16_MAX, "last"}}, {}, S::kOk);
  Check(42, "orders", {successor}, KYTESTORE_OK, S::kOk);
  Check(42, {}, {successor}, {}, S::kNotFound);
  Check(42, "orders", {successor}, {}, S::kNotFound, false);
  Check(42, "orders", {{42, "orders", true}}, {}, S::kOk);
  Check(42, {}, {other_name}, {}, S::kOk);
  Check(42, "orders", {other_name}, {}, S::kInvalidArgument);
  Check(42, "orders", {offline}, {}, S::kIOError);
  Check(42, "orders", {{}, registered}, KYTESTORE_ALREADY_EXISTS, S::kOk);
  Check(42, "orders", {{}, other_name}, KYTESTORE_ALREADY_EXISTS, S::kInvalidArgument);
  Check(42, "orders", {{}, successor}, KYTESTORE_ALREADY_EXISTS, S::kInvalidArgument);
  Check(42, "orders", {{}, registered}, KYTESTORE_OUTCOME_UNKNOWN, S::kOk);
  Check(42, "orders", {{}, {}}, KYTESTORE_OUTCOME_UNKNOWN, S::kIOError);
  Check(42, "orders", {{}, offline}, KYTESTORE_ALREADY_EXISTS, S::kIOError);
  Check(42, "orders", {{}}, KYTESTORE_UNAVAILABLE, S::kIOError);
}
}  // namespace kytestore_rocksdb::test

int main() { kytestore_rocksdb::test::Run(); }

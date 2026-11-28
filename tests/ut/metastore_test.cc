#include <cassert>

#include "kyte/metastore/options.h"

namespace kytestore::tests::metastore {
using namespace kyte::metastore;

class MemorySchema final : public SchemaBackend {
 public:
  Result Lock(std::string_view) override {
    if (locked) return {Code::kBusy, "locked"};
    locked = true;
    return {};
  }
  Result Unlock() override {
    locked = false;
    return {};
  }
  Result Version(std::string_view, uint32_t& out) override {
    out = version;
    return {};
  }
  Result Publish(std::string_view, uint32_t old, uint32_t next) override {
    assert(locked && old == version);
    version = next;
    return {};
  }
  bool locked = false;
  uint32_t version = 0;
};

int Entry(int, char**) {
  MetaStoreOptions options;
  assert(!options.Validate().ok());
  options.database = "unit";
  options.user = "unit";
  assert(options.Validate().ok());
  options.backend = "unknown";
  assert(options.Validate().code == Code::kUnsupported);
  MemorySchema backend;
  bool installed = false, interrupt = true;
  const SchemaStep steps[] = {{[&] {
                                 installed = true;
                                 return Result{};
                               },
                               [&] {
                                 assert(installed);
                                 return Result{};
                               }},
                              {[&] {
                                 return interrupt ? Result{Code::kIoError, "interrupted"} : Result{};
                               },
                               [] { return Result{}; }}};
  const SchemaPlan plan{"unit", steps};
  assert(SchemaManager::Check(backend, plan).code == Code::kConflict && !backend.locked);
  assert(SchemaManager::Apply(backend, plan).code == Code::kIoError && backend.version == 1 && !backend.locked);
  interrupt = false;
  assert(SchemaManager::Apply(backend, plan).ok() && backend.version == 2);
  assert(SchemaManager::Apply(backend, plan).ok() && SchemaManager::Check(backend, plan).ok());
  backend.version = 3;
  assert(SchemaManager::Apply(backend, plan).code == Code::kConflict && backend.version == 3);
  assert(SchemaManager::Check(backend, {"?", steps}).code == Code::kInvalidArgument);
  const SchemaPlan fresh{"fresh", {steps, 1}, 13};
  assert(SchemaManager::Apply(backend, fresh).code == Code::kConflict && backend.version == 3);
  backend.version = 0;
  assert(SchemaManager::Apply(backend, fresh).ok() && backend.version == 13);
  assert(SchemaManager::Check(backend, fresh).ok());
  return 0;
}
}  // namespace kytestore::tests::metastore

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
    return unlock_result;
  }
  Result Version(std::string_view, uint32_t& out) override {
    out = version;
    return version_result;
  }
  Result Publish(std::string_view, uint32_t old, uint32_t next) override {
    assert(locked && old == version);
    if (!publish_result.ok()) return publish_result;
    version = next;
    return {};
  }
  bool locked = false;    // A migrator currently owns the schema lock.
  uint32_t version = 0;   // Last published revision. Zero means the schema is new.
  Result version_result;  // Injected outcome of reading the published revision.
  Result publish_result;  // Injected outcome before advancing the durable revision.
  Result unlock_result;   // Outcome reported to the caller after releasing the lock.
};

static void MigrationFailures() {
  MemorySchema backend;
  unsigned applications = 0;
  Result verified{Code::kCorruption, "incomplete index"};
  const SchemaStep step{[&] {
                          ++applications;
                          return Result{};
                        },
                        [&] { return verified; }};
  const SchemaPlan plan{"catalog", {&step, 1}, 13};
  backend.locked = true;
  assert(SchemaManager::Apply(backend, plan).code == Code::kBusy && backend.locked);
  backend.locked = false;
  backend.version_result = {Code::kIoError, "version unavailable"};
  backend.unlock_result = {Code::kUnavailable, "unlock failed"};
  assert(SchemaManager::Apply(backend, plan).code == Code::kIoError && !backend.locked && !applications);
  backend.version_result = {};
  assert(SchemaManager::Apply(backend, plan).code == Code::kCorruption && backend.version == 0 && !backend.locked);
  verified = {};
  backend.publish_result = {Code::kConflict, "version changed"};
  assert(SchemaManager::Apply(backend, plan).code == Code::kConflict && backend.version == 0 && !backend.locked);
  backend.publish_result = {};
  assert(SchemaManager::Apply(backend, plan).code == Code::kUnavailable && backend.version == 13 && !backend.locked);
  backend.unlock_result = {};
  assert(SchemaManager::Apply(backend, plan).ok() && applications == 3);
  verified = {Code::kCorruption, "published index missing"};
  assert(SchemaManager::Check(backend, plan).code == Code::kCorruption && applications == 3);

  const SchemaStep missing_verify{step.apply, {}};
  const SchemaStep overflow[] = {step, step};
  for (const SchemaPlan invalid : {SchemaPlan{"catalog", {}}, SchemaPlan{"catalog", {&missing_verify, 1}},
                                   SchemaPlan{"catalog", {&step, 1}, 0}, SchemaPlan{"catalog", overflow, UINT32_MAX}}) {
    assert(SchemaManager::Apply(backend, invalid).code == Code::kInvalidArgument);
    assert(!backend.locked && applications == 3 && backend.version == 13);
  }
}

int Entry(int, char**) {
  MigrationFailures();
  MetaStoreOptions options;
  assert(options.backend == "postgres" && options.Port() == 5432);
  assert(!options.Validate().ok());
  options.database = "unit";
  options.user = "unit";
  assert(options.Validate().ok());
  options.backend = "mysql";
  assert(options.Port() == 3306);
  options.port = 5432;
  assert(options.Port() == 5432 && options.Validate().ok());
  options.port = 0;
  assert(!options.Validate().ok());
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

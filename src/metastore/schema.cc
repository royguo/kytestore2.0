#include "kyte/metastore/schema.h"

#include <algorithm>
#include <string>

namespace kyte::metastore {
Result SchemaManager::Run(SchemaBackend& backend, const SchemaPlan& plan, bool migrate) {
  const auto valid = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'; };
  if (plan.component.empty() || plan.component.size() > 64 ||
      !std::all_of(plan.component.begin(), plan.component.end(), valid) || plan.steps.empty() ||
      plan.steps.size() > UINT32_MAX)
    return {Code::kInvalidArgument, "invalid component or schema version"};
  for (const auto& step : plan.steps)
    if (!step.verify || !step.apply) return {Code::kInvalidArgument, "incomplete schema step"};
  if (migrate) {
    auto result = backend.Lock(plan.component);
    if (!result.ok()) return result;
  }
  uint32_t version = 0;
  auto result = backend.Version(plan.component, version);
  if (result.ok() && (version > plan.steps.size() || (!migrate && version != plan.steps.size()))) {
    result = {Code::kConflict, "schema " + std::string(plan.component) + " found version " + std::to_string(version) +
                                   ", expected " + std::to_string(plan.steps.size())};
  } else if (result.ok() && version == plan.steps.size()) {
    result = plan.steps.back().verify();
  } else {
    while (result.ok() && version < plan.steps.size()) {
      const auto& step = plan.steps[version];
      result = step.apply();
      if (result.ok()) result = step.verify();
      if (result.ok()) result = backend.Publish(plan.component, version);
      ++version;
    }
  }
  if (migrate) {
    auto released = backend.Unlock();
    if (result.ok()) result = std::move(released);
  }
  return result;
}
Result SchemaManager::Check(SchemaBackend& backend, const SchemaPlan& plan) { return Run(backend, plan, false); }
Result SchemaManager::Apply(SchemaBackend& backend, const SchemaPlan& plan) { return Run(backend, plan, true); }
}  // namespace kyte::metastore

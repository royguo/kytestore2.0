#pragma once

#include <cstdlib>
#include <map>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "kytestore/client/result.h"

namespace kyte::config {
class Settings {
 public:
  using Result = kytestore::client::Result;
  using Values = std::map<std::string, std::string, std::less<>>;
  Values file;   // Startup values from one role's YAML file, keyed by the long option name.
  Values flags;  // Explicit process arguments, keyed by the same names.

  std::optional<std::string_view> Find(std::string_view key, const char* environment = nullptr) const {
    if (auto it = flags.find(key); it != flags.end()) return it->second;
    if (environment) {
      if (const char* value = std::getenv(environment)) return value;
    }
    if (auto it = file.find(key); it != file.end()) return it->second;
    return {};
  }

  static Result ReadYaml(std::string_view path, Values& values, bool optional = false);
  // Extract --config before dispatching subcommands or positional arguments. Only an absent default file is optional.
  static Result ReadServerFile(std::string_view role, std::span<const std::string_view> args, Values& values,
                               std::vector<std::string_view>& remaining);
};
}  // namespace kyte::config

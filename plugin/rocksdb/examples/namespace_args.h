#pragma once

#include <charconv>
#include <string_view>

#include "kytestore_rocksdb/database.h"

namespace kytestore_rocksdb {
inline bool ParseNamespaceId(std::string_view text, uint16_t& id) {
  auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), id);
  return error == std::errc{} && end == text.data() + text.size() && id != 0;
}

// Return the first positional argument, or -1 for malformed or repeated namespace options.
inline int ReadNamespaceArgs(int argc, char** argv, Connection& connection) {
  int pos = 1;
  while (pos < argc) {
    std::string_view option(argv[pos]);
    if (option != "--namespace-id" && option != "--namespace-name") break;
    if (++pos == argc) return -1;
    if (option == "--namespace-id") {
      if (connection.namespace_id || !ParseNamespaceId(argv[pos], connection.namespace_id)) return -1;
    } else {
      if (!connection.namespace_name.empty() || !*argv[pos]) return -1;
      connection.namespace_name = argv[pos];
    }
    ++pos;
  }
  return !connection.namespace_name.empty() && !connection.namespace_id ? -1 : pos;
}
}  // namespace kytestore_rocksdb

#pragma once

#include <cstdio>
#include <string_view>

#include "kytestore/version.h"

namespace kytestore::tools {
inline bool PrintVersion(int argc, char** argv, const char* program) {
  if (argc != 2 || std::string_view(argv[1]) != "--version") return false;
  std::printf("%s %s\n", program, KYTESTORE_VERSION_STRING);
  return true;
}
}  // namespace kytestore::tools

#pragma once
#include <fstream>

#include "kytestore/client/result.h"

namespace kyte::protocol {
inline kytestore::client::Result ReadHttpToken(const std::string& path, std::string& token) {
  using kytestore::client::Code;
  std::ifstream input(path, std::ios::binary);
  if (!input) return {Code::kInvalidArgument, "cannot read HTTP token file"};
  char bytes[4097];
  input.read(bytes, sizeof(bytes));
  const auto n = input.gcount();
  if (input.bad() || n <= 0 || n >= static_cast<std::streamsize>(sizeof(bytes)))
    return {Code::kInvalidArgument, "HTTP token must be 1..4096 bytes"};
  token.assign(bytes, n);
  while (!token.empty() && (token.back() == '\r' || token.back() == '\n')) token.pop_back();
  if (token.empty() ||
      token.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~+/=") != token.npos)
    return {Code::kInvalidArgument, "invalid HTTP token"};
  return {};
}
}  // namespace kyte::protocol

#pragma once
#include <random>

#include "../ut/common/blob_assertions.h"

namespace kytestore::chaos {
using tests::blob_assertions::Check;
using tests::blob_assertions::Completion;
using tests::blob_assertions::ReadExactly;
using tests::blob_assertions::ReadExactlyOnce;
using tests::blob_assertions::Require;

inline std::string Payload(uint64_t seed, size_t bytes) {
  std::mt19937_64 random(seed);
  std::string data(bytes, '\0');
  for (auto& c : data) c = static_cast<char>(random() >> 56);
  return data;
}

}  // namespace kytestore::chaos

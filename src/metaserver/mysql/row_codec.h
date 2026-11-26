#pragma once

#include "kyte/meta/store.h"

namespace kyte::meta::mysql {
class RowCodec {
 public:
  static std::string Key(const StoreKey&);
  static StoreKey ReadKey(std::string_view);
  static std::string Encode(uint64_t namespace_id, std::string_view key, const StoreRow&);
  static StoreRow Decode(uint64_t namespace_id, std::string_view key, std::string_view bytes);
};
}  // namespace kyte::meta::mysql

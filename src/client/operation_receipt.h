#pragma once

#include "kytestore/c/status.h"

namespace kyte::control {
// MS may commit these business rejections in a replay receipt. Peers accept the same set as final decisions.
inline constexpr bool CanRecordRejection(kytestore_status_t code) {
  return code == KYTESTORE_ALREADY_EXISTS || code == KYTESTORE_NOT_FOUND || code == KYTESTORE_NAMESPACE_NOT_FOUND ||
         code == KYTESTORE_INVALID_ARGUMENT || code == KYTESTORE_CONFLICT || code == KYTESTORE_OUT_OF_RANGE ||
         code == KYTESTORE_UNSUPPORTED;
}
}  // namespace kyte::control

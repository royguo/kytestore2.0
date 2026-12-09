#pragma once

#include <string>

#include "kytestore/c/status.h"

namespace kytestore {
struct Status {
  kytestore_status_t code = KYTESTORE_OK;        // Primary public status.
  std::string message;                           // Human-readable diagnostic detail.
  kytestore_status_t cause_code = KYTESTORE_OK;  // Underlying cause when another status wraps the failure.
  bool ok() const noexcept { return code == KYTESTORE_OK; }
};
}  // namespace kytestore

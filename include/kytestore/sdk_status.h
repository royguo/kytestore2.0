#pragma once

#include <string>

#include "kytestore/c/status.h"

namespace kytestore {
struct Status {
  kytestore_status_t code = KYTESTORE_OK;
  std::string message;
  kytestore_status_t cause_code = KYTESTORE_OK;
  bool ok() const noexcept { return code == KYTESTORE_OK; }
};
}  // namespace kytestore

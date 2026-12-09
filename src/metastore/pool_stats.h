#pragma once
#include <cstdint>
namespace kyte::metastore {
struct PoolStats {
  uint64_t waits = 0;                   // Checkouts that found every connection occupied, including current waiters.
  uint64_t wait_us = 0;                 // Cumulative microseconds spent waiting for a slot by completed checkouts.
  uint64_t timeouts = 0;                // Checkouts whose slot deadline expired.
  uint64_t serialization_failures = 0;  // Statements definitively rejected by PostgreSQL with SQLSTATE 40001.
  uint64_t deadlocks = 0;               // Statements definitively rejected with SQLSTATE 40P01.
  unsigned active = 0;                  // Connections leased to callers or still opening.
  unsigned capacity = 0;                // Configured maximum connections. Zero means occupancy is unavailable.
  unsigned waiting = 0;                 // Checkouts currently blocked on a pool slot.
  unsigned peak_waiting = 0;            // Maximum simultaneous blocked checkouts since opening this pool.
};
}  // namespace kyte::metastore

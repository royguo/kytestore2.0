#pragma once

#include <chrono>

#include "metaserver/sql_store.h"

namespace kytestore::tests::postgres_metastore_driver {
// These thread-local probes observe only libpq calls on the test's controlling thread.
extern thread_local bool lose_commit_reply;   // Drop the reply after the primary has committed.
extern thread_local unsigned* command_count;  // Optional counter of all sent commands.
extern thread_local unsigned* begin_count;    // Optional counter of opened transactions.
uint64_t WaitForBlockedBackend(kyte::metastore::SqlSession&, uint64_t blocker, uint64_t exclude = 0);
void SessionGcContract(const kyte::metastore::MetaStoreOptions&);

// A background ID refill can win a serializable transaction even in a private test database.
// Mirror an SDK retry with the same mutation. Never replay an ambiguous result.
inline kyte::meta::Status RetrySerialization(const auto& attempt) {
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  for (;;) {
    auto status = attempt();
    if (status.code != KYTESTORE_BUSY || status.cause_code != KYTESTORE_CONFLICT ||
        std::chrono::steady_clock::now() >= until)
      return status;
  }
}

}  // namespace kytestore::tests::postgres_metastore_driver

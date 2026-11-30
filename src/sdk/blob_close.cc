#include "blob_io.h"

#ifdef KYTE_BLOB_DATA_CLIENT
#include <algorithm>
#include <tuple>

#include "kytestore/log.h"

namespace kytestore::blob {
void BlobIo::DispatchSeals(std::vector<kyte::meta::WriterSeal> seals, BlobDirectory::Lease charge) noexcept {
  if (seals.empty()) return;
  // The committed MS ticket owns retry. Scheduling pressure or shutdown can drop this entire first attempt.
  // Only the shared SDK runtime and the budgeted reply outlive Close. No handle or application memory is borrowed.
  try {
    BlobExecutor::Requests().Post(runtime_, [runtime = runtime_, id = id_, seals = std::move(seals),
                                             charge = std::move(charge)](bool started) mutable {
      if (!started) return;
      try {
        BlobDeadline scope(BlobDeadline::Deadline(runtime->directory.TimeoutUs()), 0);
        std::sort(seals.begin(), seals.end(), [](const auto& a, const auto& b) {
          return std::tie(a.target.disk_id, a.target.node_id, a.seal.chunk) <
                 std::tie(b.target.disk_id, b.target.node_id, b.seal.chunk);
        });
        std::array<size_t, kyte::meta::GroupGrant::kMaxTargets + 1> starts{};
        size_t groups = 0;
        for (size_t first = 0; first < seals.size();) {
          starts[groups++] = first;
          size_t next = first + 1;
          while (next < seals.size() && seals[next].target == seals[first].target) ++next;
          first = next;
        }
        starts[groups] = seals.size();
        auto delivered = BlobExecutor::Parallel(runtime, groups, [&](size_t index) -> Status {
          const auto& first = seals[starts[index]];
          std::array<protocol::DiskSeal, protocol::kDiskSealBatch> batch;
          for (size_t i = starts[index]; i < starts[index + 1];) {
            const auto n = std::min(starts[index + 1] - i, batch.size());
            for (size_t j = 0; j < n; ++j) batch[j] = seals[i + j].seal;
            uint64_t mask = 0;
            auto s = runtime->disks.SealBatch(id, first.target, first.endpoint, std::span(batch).first(n), mask);
            if (!s.ok()) return s;
            if (mask != (UINT64_C(1) << n) - 1)
              LOG_EVERY_N_SECONDS(
                  WARNING, 30, (logging::Fields{0, first.target.node_id, first.target.disk_id}),
                  "writer Seal incomplete namespace=%llu blob=%llu task=%llu confirmed_mask=%llx count=%zu",
                  (unsigned long long)id.high, (unsigned long long)id.low, (unsigned long long)batch[0].task,
                  (unsigned long long)mask, n);
            i += n;
          }
          return {};
        });
        if (!delivered.ok())
          LOG_EVERY_N_SECONDS(WARNING, 30, "writer Seal deferred namespace=%llu blob=%llu code=%s",
                              (unsigned long long)id.high, (unsigned long long)id.low,
                              kytestore_status_label(delivered.code));
      } catch (...) {
        LOG_EVERY_N_SECONDS(WARNING, 30, "writer Seal delivery deferred to MS namespace=%llu blob=%llu",
                            (unsigned long long)id.high, (unsigned long long)id.low);
      }
    });
  } catch (...) {
    // Publication has already committed and MS owns every unconfirmed slot.
  }
}
}  // namespace kytestore::blob
#endif

#include "metastore_profile.h"

#include <algorithm>
#include <fstream>
#include <stdexcept>

namespace kytestore::benchmarks::metaserver {
void WriteStageProfile(const char* path, const std::vector<StageProfile>& threads, bool native) {
  std::ofstream file(path);
  file.exceptions(std::ios::failbit | std::ios::badbit);
  file << "stage,attempts,busy,empty,service_us,p50_us,p99_us,transactions,conflicts,gets,ranges,commits,mutations,"
          "read_bytes,write_bytes,point_wait_us,range_wait_us,commit_wait_us,certified_creates,snapshot_refreshes,"
          "snapshot_capped,issuer_creates,issuer_boundaries,receipt_gets,decision_probes\n";
  constexpr std::array names{"create",     "open_read", "close",         "claim",       "report",
                             "open_write", "delete",    "prepare_group", "commit_group"};
  static_assert(names.size() == static_cast<size_t>(Stage::Count));
  for (size_t i = 0; i < names.size(); ++i) {
    StageCost sum;
    uint64_t elapsed = 0;
    for (const auto& t : threads) {
      const auto& s = t[i];
      sum.latency_us.insert(sum.latency_us.end(), s.latency_us.begin(), s.latency_us.end());
      for (auto duration : s.latency_us) elapsed += duration;
      for (auto field : std::initializer_list<uint64_t StageCost::*>{&StageCost::busy,
                                                                     &StageCost::empty,
                                                                     &StageCost::transactions,
                                                                     &StageCost::conflicts,
                                                                     &StageCost::gets,
                                                                     &StageCost::ranges,
                                                                     &StageCost::commits,
                                                                     &StageCost::mutations,
                                                                     &StageCost::read_bytes,
                                                                     &StageCost::write_bytes,
                                                                     &StageCost::point_ns,
                                                                     &StageCost::range_ns,
                                                                     &StageCost::commit_ns,
                                                                     &StageCost::certified_creates,
                                                                     &StageCost::snapshot_refreshes,
                                                                     &StageCost::snapshot_capped,
                                                                     &StageCost::issuer_creates,
                                                                     &StageCost::issuer_boundaries,
                                                                     &StageCost::receipt_gets,
                                                                     &StageCost::decision_probes})
        sum.*field += s.*field;
    }
    auto& values = sum.latency_us;
    if (values.empty()) continue;
    std::sort(values.begin(), values.end());
    file << names[i] << ',' << values.size() << ',' << sum.busy << ',' << sum.empty << ',' << elapsed << ','
         << values[(values.size() - 1) / 2] << ',' << values[(99 * values.size() - 1) / 100];
    if (native) {
      file << ',' << sum.transactions << ',' << sum.conflicts << ',' << sum.gets << ',' << sum.ranges << ','
           << sum.commits << ',' << sum.mutations << ',' << sum.read_bytes << ',' << sum.write_bytes << ','
           << sum.point_ns / 1000 << ',' << sum.range_ns / 1000 << ',' << sum.commit_ns / 1000 << ','
           << sum.certified_creates << ',' << sum.snapshot_refreshes << ',' << sum.snapshot_capped << ','
           << sum.issuer_creates << ',' << sum.issuer_boundaries << ',' << sum.receipt_gets << ','
           << sum.decision_probes;
    } else {
      file << ",,,,,,,,,,,,,,,,,,";
    }
    file << '\n';
  }
  file.close();
}
}  // namespace kytestore::benchmarks::metaserver

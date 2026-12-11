#include "protocol/topology/types.h"

#include <algorithm>

#include "common/system_util.h"

namespace kyte::root::topology {
using kytestore::SystemUtil;
Result Request::Validate() const {
  if (!cluster || !ns || !shards || group.empty() || group.size() > 128 ||
      std::any_of(group.begin(), group.end(), [](unsigned char c) { return c < 32 || c == 127; }))
    return {Code::kInvalidArgument, "invalid topology scope"};
  if (op == Op::List) return {};
  uint64_t high, low;
  if (!SystemUtil::ParseStorageId(incarnation, high, low) || !(high || low))
    return {Code::kInvalidArgument, "invalid registration incarnation"};
  if (op == Op::Join) {
    if (member.sdk_id || !member.ipv4 || !member.port || member.read_only > 1 || !ttl_ms || ttl_ms > kMaxLeaseMs ||
        sequence)
      return {Code::kInvalidArgument, "invalid member or TTL"};
  } else if (!member.sdk_id || (op == Op::Renew && !sequence) || (op != Op::Renew && op != Op::Leave)) {
    return {Code::kInvalidArgument, "invalid membership ticket"};
  }
  return {};
}

}  // namespace kyte::root::topology

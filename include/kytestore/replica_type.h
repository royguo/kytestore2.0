#pragma once

#include <stdint.h>

enum { KYTESTORE_REPLICA_1=1, KYTESTORE_REPLICA_3=2, KYTESTORE_EC_6_3=3, KYTESTORE_NO_EC_SHARD=0xffff };

#ifdef __cplusplus
namespace kytestore {
enum class ReplicaType : uint16_t {
  Replica1 = KYTESTORE_REPLICA_1,
  Replica3 = KYTESTORE_REPLICA_3,
  Ec6_3 = KYTESTORE_EC_6_3,
};
}  // namespace kytestore
#endif

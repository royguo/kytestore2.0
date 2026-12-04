#pragma once

#include <stdint.h>

enum { KYTESTORE_REPLICA = 1, KYTESTORE_EC_AW = 3, KYTESTORE_EC_UAW = 4, KYTESTORE_NO_EC_SHARD = 0xffff };

// EC modes accept D >= 2 and 1 <= P <= D. AW uses D+P slots and UAW uses D+2P, up to 64.
// The logical stripe is divisible by D and at most 16 MiB. A zero stripe selects D * 64 KiB.
// Omitting both counts selects 8+3. Replication takes an empty EC layout.
typedef struct {
  uint16_t data_units;         // Number of data rows per stripe.
  uint16_t parity_units;       // Number of parity rows per stripe.
  uint32_t stripe_size_bytes;  // Logical bytes in a complete stripe across all data rows.
} kytestore_ec_layout_t;

#ifdef __cplusplus
namespace kytestore {
enum class ReplicaType : uint16_t {
  Replica = KYTESTORE_REPLICA,
  EcAw = KYTESTORE_EC_AW,
  EcUaw = KYTESTORE_EC_UAW,
};
using EcLayout = kytestore_ec_layout_t;
}  // namespace kytestore
#endif

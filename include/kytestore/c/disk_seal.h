#ifndef KYTESTORE_C_DISK_SEAL_H
#define KYTESTORE_C_DISK_SEAL_H
#include <stdint.h>

// Internal Chunk Client decision. Every field is encoded explicitly on the wire.
typedef struct kytestore_disk_seal {
  uint64_t task;      // Persistent task in the requesting MS namespace.
  uint64_t chunk;     // Physical Chunk ID on the bound target disk.
  uint64_t uid;       // Disk-local incarnation that may consume the decision.
  uint64_t revision;  // Authoritative Seal revision within the logical Group.
  uint64_t time;      // Canonical Seal time assigned by MS, in microseconds.
  uint64_t end;       // Physical EOF in bytes, including zero for an empty redo unit.
} kytestore_disk_seal_t;
#endif

#ifndef KYTESTORE_C_IO_LIMITS_H
#define KYTESTORE_C_IO_LIMITS_H

#define KYTESTORE_IO_SOFT_LIMIT (16u * 1024u * 1024u)
#define KYTESTORE_IO_HARD_LIMIT (64u * 1024u * 1024u)
#define KYTESTORE_APPEND_BATCH_TARGET (4u * 1024u * 1024u)
// Includes space for at least one 64 MiB request with conservative accounting.
#define KYTESTORE_DEFAULT_INFLIGHT_BYTES (256ULL * 1024ULL * 1024ULL)

#endif

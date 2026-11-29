// Build as a shared library for metastore_rocks_create.py. Each call performs the four insert-if-absent decisions
// of a cache-hit CreateBlob in one transaction. The Python comparison issues the same native operations separately.
#include <rocksdb/c.h>
#include <stdint.h>
#include <time.h>

struct catalog_entry {
  const char* key;    // Binary catalog key, owned by the caller through commit.
  size_t key_size;    // Number of bytes in key.
  const char* value;  // Encoded metadata, owned by the caller through commit.
  size_t value_size;  // Number of bytes in value.
};

static uint64_t monotonic_ns(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

int rocks_create(rocksdb_transactiondb_t* db, const rocksdb_writeoptions_t* writes,
                 const rocksdb_transaction_options_t* options, const rocksdb_readoptions_t* reads,
                 const struct catalog_entry entries[4], uint64_t* body_ns, uint64_t* commit_ns) {
  const uint64_t start = monotonic_ns();
  rocksdb_transaction_t* tx = rocksdb_transaction_begin(db, writes, options, NULL);
  if (!tx) return 1;
  char* error = NULL;
  int duplicate = 0;
  for (size_t i = 0; i < 4; ++i) {
    const struct catalog_entry* e = &entries[i];
    size_t size;
    char* old = rocksdb_transaction_get_for_update(tx, reads, e->key, e->key_size, &size, 1, &error);
    if (old) {
      rocksdb_free(old);
      duplicate = 1;
    }
    if (error || duplicate) break;
    rocksdb_transaction_put(tx, e->key, e->key_size, e->value, e->value_size, &error);
    if (error) break;
  }
  const uint64_t prepared = monotonic_ns();
  if (!error && !duplicate) rocksdb_transaction_commit(tx, &error);
  const int failed = error != NULL || duplicate;
  if (error) rocksdb_free(error);
  rocksdb_transaction_destroy(tx);
  *body_ns = prepared - start;
  *commit_ns = monotonic_ns() - prepared;
  return failed;
}

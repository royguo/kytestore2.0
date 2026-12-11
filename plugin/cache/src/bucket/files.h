#pragma once

#include <iosfwd>
#include <map>

#include "bucket/store.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::cache {
// CURRENT identifies a single native RocksDB MANIFEST shared by both column families.
// Only immutable table files have separate Blob bindings. The MANIFEST bytes are stored inline.
struct FileDirectory {
  struct Table {
    bool operator==(const Table&) const = default;
    uint64_t token = 0;  // Random immutable object name within this bucket, unrelated to the access order.
    uint64_t bytes = 0;  // Exact file size reported by RocksDB.
  };
  std::map<std::string, Table> tables;  // Native SST basename to its remote file.
  std::string current;                  // Native MANIFEST basename without the newline in CURRENT.
  std::string manifest;                 // Complete committed prefix at the size reported by RocksDB.

  static constexpr size_t kMaxBytes = 64u << 20;
  Status Encode(std::string_view identity, std::string& bytes) const;
  Status Decode(std::string_view identity, std::string_view bytes);
};

// One private set of immutable files per bucket. The MS writer lease guards the only reachable directory.
class RemoteFiles {
 public:
  RemoteFiles(const Sdk& sdk, uint16_t ns, std::string identity);
  Status Restore(BucketStore& store, BlobId head);
  Status Publish(BucketStore& store, std::string_view resource, kytestore_lease_state_t& grant);
  void Collect(std::string_view resource, const kytestore_lease_state_t& grant) const;

 private:
  Status Upload(const std::string& name, uint64_t bytes, std::istream& source, BlobId& id) const;
  Status Download(BlobId id, uint64_t expected, std::ostream& dest) const;
  Status Capture(BucketStore& store, FileDirectory& files) const;
  std::string TableName(uint64_t token) const;

  const Sdk& sdk_;              // Borrowed from the Cache instance.
  const uint16_t ns_;           // Business namespace of every binding.
  const std::string identity_;  // Immutable cache descriptor ID and bucket number.
  const std::string prefix_;    // Private prefix with a trailing slash, shared by this bucket's files.
  std::map<std::string, FileDirectory::Table> tables_;  // Bindings in the published directory.
};
}  // namespace kytestore::cache

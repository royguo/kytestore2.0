#pragma once

#include <iosfwd>
#include <map>

#include "bucket/store.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::cache {
class Ownership;
// CURRENT identifies a single native RocksDB MANIFEST shared by both column families.
// Each live SST or BlobDB value file has one immutable Blob binding. The MANIFEST bytes are stored inline.
struct FileDirectory {
  struct Entry {
    bool operator==(const Entry&) const = default;
    uint64_t token = 0;  // Random immutable object name within this bucket, unrelated to the access order.
    uint64_t bytes = 0;  // Native file size before any EC stripe padding.
  };
  std::map<std::string, Entry> entries;  // Native .sst or .blob basename to its remote file.
  std::string current;                   // Native MANIFEST basename without the newline in CURRENT.
  std::string manifest;                  // Complete committed prefix at the size reported by RocksDB.

  static constexpr size_t kMaxBytes = 64u << 20;
  Status Encode(std::string_view identity, std::string& bytes) const;
  Status Decode(std::string_view identity, std::string_view bytes);
};

// One private set of immutable files per bucket. The MS writer lease guards the only reachable directory.
class RemoteFiles {
 public:
  RemoteFiles(const Sdk& sdk, const Options& options, std::string identity, uint32_t bucket);
  Status Restore(BucketStore& store, BlobId head);
  Status Publish(BucketStore& store, Ownership& ownership);
  void Collect(const Ownership& ownership) const;

 private:
  Status Upload(const std::string& name, uint64_t bytes, std::istream& source, BlobCreateOptions options, BlobId& id,
                bool retry = false) const;
  Status Download(BlobId id, uint64_t expected, std::ostream& dest) const;
  Status Capture(BucketStore& store, FileDirectory& files) const;
  std::string ObjectPath(std::string_view file, uint64_t token) const;

  const Sdk& sdk_;                  // Borrowed from the Cache instance.
  const BlobCreateOptions native_;  // Resolved protection for SST and BlobDB files, independent of the local writer.
  const uint32_t upload_mib_per_second_;  // Target logical throughput in MiB/s for a multi-part upload.
  const std::string identity_;            // Immutable cache descriptor ID and bucket number.
  const uint32_t bucket_;                 // Slot within the shared shard grant.
  const std::string prefix_;              // Private prefix with a trailing slash, shared by this bucket's files.
  std::map<std::string, FileDirectory::Entry> entries_;  // Bindings in the published directory.
};
}  // namespace kytestore::cache

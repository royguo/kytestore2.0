#pragma once

#include <kytestore/cpp/sdk.h>
#include <rocksdb/io_status.h>

#include <atomic>
#include <vector>

#include "kytestore_rocksdb/database.h"

namespace kytestore_rocksdb {
using rocksdb::IOStatus;
IOStatus ToIO(const kytestore::Status& status, const std::string& operation);
bool SameId(kytestore::BlobId left, kytestore::BlobId right);

class Catalog {
 public:
  IOStatus Connect(const Connection& connection, bool create_missing_namespace = false);
  IOStatus Enter(Mode mode);
  IOStatus Leave();
  const std::string& registration() const { return registration_; }
  IOStatus Owners(std::vector<Owner>* result);
  IOStatus Release(const Owner& owner);
  IOStatus Collect();
  IOStatus Find(const std::string& name, kytestore::BlobId* id) const;
  IOStatus Create(const std::string& name, kytestore::BlobId* id, bool data = false);
  IOStatus Link(kytestore::BlobId id, const std::string& name);
  IOStatus Unlink(kytestore::BlobId id, const std::string& name);
  IOStatus Rename(kytestore::BlobId id, const std::string& from, const std::string& to, bool replace);
  IOStatus List(const std::string& prefix, std::vector<kytestore::BlobBinding>* items) const;
  std::string Temporary();
  kytestore::Sdk& sdk() { return sdk_; }

 private:
  IOStatus OpenNamespace(const std::string& name, bool create_missing);
  IOStatus CheckMaintenance() const;
  IOStatus Acquire(const std::string& name);
  IOStatus CollectPrefix(const std::string& prefix);
  kytestore::Sdk sdk_;     // Independent public SDK instance for this DB or maintenance session.
  std::string root_;       // Versioned Blob name prefix ending in a slash.
  uint16_t replicas_ = 0;  // Copies for new file, directory and registration Blobs.
  uint16_t namespace_id_ = KYTESTORE_DEFAULT_NAMESPACE_ID;  // Resolved ID for this DB and its registrations.
  std::string registration_;                                // Relative binding owned until Leave.
  kytestore::BlobId identity_{};       // Prevents a late cleanup from removing another owner's binding.
  std::atomic<uint64_t> sequence_{0};  // Unique staging name counter within this registration.
};
}  // namespace kytestore_rocksdb

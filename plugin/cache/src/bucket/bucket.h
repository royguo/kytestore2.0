#pragma once
#include "bucket/publisher.h"

namespace kytestore::cache {
enum class Operation { Put, Get, Delete, Exist, Touch };

// One independently fenced bucket. A private store becomes reachable only after recovery is complete.
class Bucket {
 public:
  Bucket(const Sdk&, const PeerConnection&, const Options&, std::string identity);
  ~Bucket();
  Status Start(uint64_t sdk_id);
  void Stop();
  Status Apply(Operation, std::string_view key, std::string_view value, uint64_t ttl_ms, std::string& result);
  Status Read(Operation, std::string_view key, std::string& result);
  Status Handle(std::string_view request, std::string& result);
  Status Flush();

 private:
  Status Activate(bool clean);
  void Retire();
  void Maintain();
  void TryPublish(bool manual);
  const PeerConnection& peer_;  // Peer registration and background route snapshots outlive Stop.
  const Options options_;       // Configuration for each private DB opened under a fresh grant.
  Ownership ownership_;         // Per-bucket renewal and local admission window.
  Publisher publisher_;         // Handles recovery and immutable publication for this bucket.
  uint64_t sdk_id_ = 0;         // Set before starting the maintenance worker.
  std::mutex control_;          // Serializes activation, publication, retirement and cleanup. Never acquired by Apply.
  std::mutex local_;            // Serializes local KV operations. Replacing store_ requires control_ then local_.
  std::unique_ptr<BucketStore> store_;  // Null while in standby or recovering under the next fence.
  std::atomic<bool> stopping_{false};   // Reject new operations while finishing the last publication.
  std::thread worker_;                  // Waits for native flush and takes over vacant ownership in the background.
};
}  // namespace kytestore::cache

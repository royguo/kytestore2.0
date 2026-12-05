#pragma once
#include <string>

#include "chunkserver/io_util.h"

namespace kyte::v2::local {
class StoreIdentity {
 public:
  static Result RandomId(std::string& out);
  static Result LoadNode(const std::string& directory, bool allow_create, std::string& id);
};
// A server holds an exclusive lease. Offline inspectors share an existing lease.
class DiskMetadataDirectory {
 public:
  Result Open(const std::string& directory, std::string_view expected_node, bool allow_create,
              std::string_view expected_disk = {});
  // A stopped disk or an immutable copy must already contain its lease and identity.
  Result OpenForInspection(const std::string& directory);
  static Result Publish(int directory_fd, std::string_view disk_id, std::string_view node_id, uint64_t write_seq_limit);
  int fd() const { return directory_fd_.value; }
  const std::string& disk_id() const { return disk_id_; }
  const std::string& node_id() const { return node_id_; }
  bool created() const { return created_; }
  uint64_t write_seq_limit() const { return write_seq_limit_; }

 private:
  Result OpenImpl(const std::string&, std::string_view, bool, std::string_view, bool inspecting);
  IoUtil::Fd directory_fd_, lock_fd_;
  std::string disk_id_, node_id_;
  uint64_t write_seq_limit_ = 0;
  bool created_ = false;
};

}  // namespace kyte::v2::local

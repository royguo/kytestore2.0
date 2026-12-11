#pragma once
#include "metastore/fdb/database.h"
#include "rootserver/topology/directory.h"
namespace kyte::metastore::fdb {
class TopologyRows final : public root::topology::Rows {
 public:
  TopologyRows(FDBTransaction* tx, std::string prefix) : tx_(tx), prefix_(std::move(prefix)) {}
  std::optional<std::string> Get(std::string_view key) override {
    return Database::Get(tx_, prefix_ + std::string(key));
  }
  void Put(std::string_view key, std::string_view value) override {
    Database::Set(tx_, prefix_ + std::string(key), value);
  }
  void Erase(std::string_view key) override { Database::Erase(tx_, prefix_ + std::string(key)); }
  std::vector<std::string> Members() override {
    auto rows = Database::Range(tx_, prefix_ + "m", prefix_ + "n", root::topology::Directory::kMaxMembers + 1);
    if (rows.size() > root::topology::Directory::kMaxMembers)
      throw Failure{{Code::kCorruption, "too many member rows"}};
    std::vector<std::string> values;
    for (auto& row : rows) values.push_back(std::move(row.second));
    return values;
  }

 private:
  FDBTransaction* tx_;  // Transaction owned and retried by the RS registry.
  std::string prefix_;  // Physical cluster, namespace and plugin group.
};
}  // namespace kyte::metastore::fdb

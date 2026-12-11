#pragma once
#include <map>
#include <mutex>

#include "rootserver/topology/directory.h"

namespace kytestore::tests {
class TopologyFixture {
 public:
  using Request = kyte::root::topology::Request;
  using Reply = kyte::root::topology::Reply;
  client::Result Apply(const Request& req, Reply& reply, uint64_t now) {
    std::lock_guard lock(mutex_);
    auto key = kyte::root::topology::Directory::Prefix(req);
    auto& table = tables_[key];
    Transaction rows(table);
    auto result = kyte::root::topology::Directory::Apply(rows, now, req, reply);
    if (result.ok()) table = std::move(rows.records);
    return result;
  }

 private:
  using Table = std::map<std::string, std::string, std::less<>>;
  struct Transaction final : kyte::root::topology::Rows {
    explicit Transaction(const Table& input) : records(input) {}
    std::optional<std::string> Get(std::string_view key) override {
      auto it = records.find(key);
      if (it == records.end()) return std::nullopt;
      return it->second;
    }
    void Put(std::string_view key, std::string_view value) override { records[std::string(key)] = value; }
    void Erase(std::string_view key) override { records.erase(std::string(key)); }
    std::vector<std::string> Members() override {
      std::vector<std::string> out;
      for (auto i = records.lower_bound("m"); i != records.lower_bound("n"); ++i) out.push_back(i->second);
      return out;
    }
    Table records;  // Writable snapshot, committed only on a successful decision.
  };
  std::mutex mutex_;
  std::map<std::string, Table> tables_;
};
}  // namespace kytestore::tests

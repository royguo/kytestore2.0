#include "rootserver/sql/store.h"

namespace kyte::root {
using metastore::SqlBytes;
using metastore::SqlRows;
using metastore::SqlSession;
class SqlTopologyRows final : public topology::Rows {
 public:
  SqlTopologyRows(SqlSession& db, uint64_t cluster, std::string prefix)
      : db_(db), cluster_(cluster), prefix_(std::move(prefix)) {}
  std::optional<std::string> Get(std::string_view key) override {
    SqlRows rows;
    auto encoded = prefix_ + std::string(key);
    Require(db_.QueryBytes("SELECT value_bytes FROM rs_plugin_topology WHERE cluster_id=? AND record_key=?",
                           {cluster_, SqlBytes{encoded}}, rows));
    if (rows.empty()) return std::nullopt;
    return Value(rows.front());
  }
  void Put(std::string_view key, std::string_view value) override {
    auto encoded = prefix_ + std::string(key);
    auto query = db_.Postgres() ? "INSERT INTO rs_plugin_topology(cluster_id,record_key,value_bytes) VALUES(?,?,?) "
                                  "ON CONFLICT(cluster_id,record_key) DO UPDATE SET value_bytes=EXCLUDED.value_bytes"
                                : "INSERT INTO rs_plugin_topology(cluster_id,record_key,value_bytes) VALUES(?,?,?) "
                                  "ON DUPLICATE KEY UPDATE value_bytes=VALUES(value_bytes)";
    Require(db_.Write(query, {cluster_, SqlBytes{encoded}, SqlBytes{value}}));
  }
  void Erase(std::string_view key) override {
    auto encoded = prefix_ + std::string(key);
    Require(
        db_.Write("DELETE FROM rs_plugin_topology WHERE cluster_id=? AND record_key=?", {cluster_, SqlBytes{encoded}}));
  }
  std::vector<std::string> Members() override {
    const auto lower = prefix_ + "m", upper = prefix_ + "n";
    SqlRows rows;
    Require(
        db_.QueryBytes("SELECT value_bytes FROM rs_plugin_topology WHERE cluster_id=? AND record_key>=? "
                       "AND record_key<? ORDER BY record_key LIMIT 65536",
                       {cluster_, SqlBytes{lower}, SqlBytes{upper}}, rows));
    if (rows.size() > topology::Directory::kMaxMembers) throw Result{Code::kCorruption, "too many member rows"};
    std::vector<std::string> values;
    for (auto& row : rows) values.push_back(Value(row));
    return values;
  }

 private:
  static void Require(Result s) {
    if (!s.ok()) throw s;
  }
  static std::string Value(std::vector<std::optional<std::string>>& row) {
    if (row.size() != 1 || !row[0]) throw Result{Code::kCorruption, "invalid plugin topology value"};
    return std::move(*row[0]);
  }
  SqlSession& db_;      // Transaction owned by the current RS request.
  uint64_t cluster_;    // Physical cluster owning these records.
  std::string prefix_;  // Namespace and group prefix in the primary key.
};
Result SqlRootStore::PluginTopology(const topology::Request& r, topology::Reply& out) {
  if (r.cluster != cluster_id_) return {Code::kClusterMismatch};
  for (unsigned attempt = 1;; ++attempt) {
    auto s = TopologyTransaction(r, out);
    if (attempt >= 4 || s.code != Code::kBusy || s.cause != Code::kConflict) return s;
  }
}
Result SqlRootStore::TopologyTransaction(const topology::Request& r, topology::Reply& out) {
  std::unique_ptr<SqlSession> db;
  auto s = pool_.Acquire(db);
  if (s.ok()) s = db->Begin(SqlSession::Isolation::Serializable);
  if (s.ok()) s = db->CheckAuthority();
  uint64_t now = 0;
  if (s.ok()) s = ReadClock(*db, now);
  if (!s.ok()) return StorageStatus(std::move(s));
  SqlTopologyRows rows(*db, cluster_id_, topology::Directory::Prefix(r));
  topology::Reply reply;
  try {
    s = topology::Directory::Apply(rows, now, r, reply);
  } catch (const Result& e) {
    return StorageStatus(e);
  }
  if (!s.ok()) return s;
  s = db->Commit();
  if (s.ok()) out = std::move(reply);
  return StorageStatus(std::move(s));
}
}  // namespace kyte::root

#include "store.h"

namespace kyte::root {
using namespace metastore;
Result MysqlRootStore::Schema(SchemaAction action) {
  static constexpr MysqlColumn nodes[] = {{"node_id", "binary(16)"}};
  static constexpr MysqlColumn disks[] = {
      {"disk_id","binary(16)"}, {"node_id","binary(16)"}, {"ip","varbinary(15)",true}, {"port","smallint unsigned",true},
      {"session","bigint unsigned"}, {"renewals","bigint unsigned"}, {"heartbeat_sn","bigint unsigned"}, {"period_s","int unsigned"}, {"expires_us","bigint unsigned"}};
  static constexpr MysqlColumn attempts[] = {
      {"session","bigint unsigned",false,"auto_increment"}, {"attempt_id","binary(16)"}, {"disk_id","binary(16)"}};
  static constexpr MysqlIndex node_keys[] = {{"PRIMARY","node_id",true}};
  static constexpr MysqlIndex disk_keys[] = {
      {"PRIMARY","disk_id",true}, {"by_node","node_id,disk_id",false}, {"by_endpoint","ip,port",true}};
  static constexpr MysqlIndex attempt_keys[] = {{"PRIMARY","session",true}, {"by_attempt","attempt_id",true}};
  static constexpr MysqlTable tables[] = {
    {"rs_nodes", "CREATE TABLE IF NOT EXISTS rs_nodes(node_id BINARY(16) PRIMARY KEY) ENGINE=InnoDB", nodes, node_keys},
    {"rs_disks", "CREATE TABLE IF NOT EXISTS rs_disks(disk_id BINARY(16) PRIMARY KEY,node_id BINARY(16) NOT NULL,"
      "ip VARBINARY(15),port SMALLINT UNSIGNED,session BIGINT UNSIGNED NOT NULL,renewals BIGINT UNSIGNED NOT NULL,"
      "heartbeat_sn BIGINT UNSIGNED NOT NULL,period_s INT UNSIGNED NOT NULL,expires_us BIGINT UNSIGNED NOT NULL,"
      "INDEX by_node(node_id,disk_id),UNIQUE KEY by_endpoint(ip,port)) ENGINE=InnoDB", disks, disk_keys},
    {"rs_attempts", "CREATE TABLE IF NOT EXISTS rs_attempts(session BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,"
      "attempt_id BINARY(16) NOT NULL,disk_id BINARY(16) NOT NULL,UNIQUE KEY by_attempt(attempt_id)) ENGINE=InnoDB", attempts, attempt_keys}};
  std::unique_ptr<MysqlSession> session;
  auto result = pool_.Acquire(session);
  if (!result.ok()) return result;
  MysqlSchemaBackend backend(*session);
  const auto run = [&](bool apply) -> Result {
    for (const auto& table : tables) {
      auto status = apply ? backend.EnsureTable(table) : backend.VerifyTable(table);
      if (!status.ok()) return status;
    }
    return {};
  };
  const SchemaStep steps[] = {{[&]{ return run(true); }, [&]{ return run(false); }}};
  const SchemaPlan plan{"rootserver", steps};
  return action == SchemaAction::Apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan);
}
}  // namespace kyte::root

#include "kytestore/system_util.h"
#include "store.h"

namespace kyte::root {
using namespace metastore;
Result SqlRootStore::Schema(SchemaAction action) {
  static constexpr SqlColumn scope{"cluster_id", "bigint unsigned"};
  static constexpr SqlColumn clusters[] = {scope, {"namespace_id", "bigint unsigned"}};
  static constexpr SqlColumn nodes[] = {scope, {"node_id", "binary(16)"}};
  static constexpr SqlColumn disks[] = {scope,
                                        {"disk_id", "binary(16)"},
                                        {"node_id", "binary(16)"},
                                        {"ip", "varbinary(15)", true},
                                        {"port", "smallint unsigned", true},
                                        {"session", "bigint unsigned"},
                                        {"renewals", "bigint unsigned"},
                                        {"heartbeat_sn", "bigint unsigned"},
                                        {"period_s", "int unsigned"},
                                        {"expires_us", "bigint unsigned"},
                                        {"accepts_new_groups", "tinyint unsigned"}};
  static constexpr SqlColumn attempts[] = {{"session", "bigint unsigned", false, "auto_increment"},
                                           scope,
                                           {"attempt_id", "binary(16)"},
                                           {"disk_id", "binary(16)"}};
  static constexpr SqlColumn metas[] = {scope,
                                        {"ip", "varbinary(15)"},
                                        {"port", "smallint unsigned"},
                                        {"instance_id", "binary(16)"},
                                        {"heartbeat_sn", "bigint unsigned"},
                                        {"period_s", "int unsigned"},
                                        {"expires_us", "bigint unsigned"}};
  static constexpr SqlIndex cluster_keys[] = {{"PRIMARY", "cluster_id", true}, {"by_namespace", "namespace_id", true}};
  static constexpr SqlIndex node_keys[] = {{"PRIMARY", "cluster_id,node_id", true}};
  static constexpr SqlIndex disk_keys[] = {{"PRIMARY", "cluster_id,disk_id", true},
                                           {"by_node", "cluster_id,node_id,disk_id", false},
                                           {"by_endpoint", "cluster_id,ip,port", true}};
  static constexpr SqlIndex attempt_keys[] = {{"PRIMARY", "session", true},
                                              {"by_attempt", "cluster_id,attempt_id", true}};
  static constexpr SqlIndex meta_keys[] = {{"PRIMARY", "cluster_id,ip,port", true}};
  static constexpr SqlTable tables[] = {
      {"rs_clusters",
       "CREATE TABLE IF NOT EXISTS rs_clusters(cluster_id BIGINT UNSIGNED PRIMARY KEY,namespace_id BIGINT UNSIGNED NOT "
       "NULL,"
       "UNIQUE KEY by_namespace(namespace_id)) ENGINE=InnoDB",
       clusters, cluster_keys},
      {"rs_nodes",
       "CREATE TABLE IF NOT EXISTS rs_nodes(cluster_id BIGINT UNSIGNED NOT NULL,node_id BINARY(16) NOT NULL,"
       "PRIMARY KEY(cluster_id,node_id)) ENGINE=InnoDB",
       nodes, node_keys},
      {"rs_disks",
       "CREATE TABLE IF NOT EXISTS rs_disks(cluster_id BIGINT UNSIGNED NOT NULL,disk_id BINARY(16) NOT NULL,node_id "
       "BINARY(16) NOT NULL,"
       "ip VARBINARY(15),port SMALLINT UNSIGNED,session BIGINT UNSIGNED NOT NULL,renewals BIGINT UNSIGNED NOT NULL,"
       "heartbeat_sn BIGINT UNSIGNED NOT NULL,period_s INT UNSIGNED NOT NULL,expires_us BIGINT UNSIGNED NOT NULL,"
       "PRIMARY KEY(cluster_id,disk_id),INDEX by_node(cluster_id,node_id,disk_id),UNIQUE KEY "
       "by_endpoint(cluster_id,ip,port)) ENGINE=InnoDB",
       std::span(disks).first(std::size(disks) - 1), disk_keys},
      {"rs_attempts",
       "CREATE TABLE IF NOT EXISTS rs_attempts(session BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,cluster_id BIGINT "
       "UNSIGNED NOT NULL,"
       "attempt_id BINARY(16) NOT NULL,disk_id BINARY(16) NOT NULL,UNIQUE KEY by_attempt(cluster_id,attempt_id)) "
       "ENGINE=InnoDB",
       attempts, attempt_keys},
      {"rs_metaservers",
       "CREATE TABLE IF NOT EXISTS rs_metaservers(cluster_id BIGINT UNSIGNED NOT NULL,ip VARBINARY(15) NOT NULL,"
       "port SMALLINT UNSIGNED NOT NULL,instance_id BINARY(16) NOT NULL,heartbeat_sn BIGINT UNSIGNED NOT NULL,period_s "
       "INT UNSIGNED NOT NULL,"
       "expires_us BIGINT UNSIGNED NOT NULL,PRIMARY KEY(cluster_id,ip,port)) ENGINE=InnoDB",
       metas, meta_keys}};
  std::unique_ptr<SqlSession> session;
  auto result = pool_.Acquire(session);
  if (!result.ok()) return result;
  result = session->CheckAuthority();
  if (!result.ok()) return result;
  SqlSchemaBackend backend(*session);
  const auto run = [&](bool apply, bool with_eligibility = false) -> Result {
    for (auto table : tables) {
      if (with_eligibility && table.name == "rs_disks") table.columns = disks;
      auto status = apply ? backend.EnsureTable(table) : backend.VerifyTable(table);
      if (!status.ok()) return status;
    }
    return {};
  };
  // MySQL DDL commits independently. A retry after ALTER must verify the column in place.
  const auto add_eligibility = [&]() -> Result {
    if (session->Postgres())
      return session->Admin(
          "ALTER TABLE rs_disks ADD COLUMN IF NOT EXISTS accepts_new_groups SMALLINT NOT NULL "
          "DEFAULT 0 CHECK (accepts_new_groups BETWEEN 0 AND 255)");
    SqlRows columns;
    auto status = session->Query(
        "SELECT column_name FROM information_schema.columns WHERE table_schema=DATABASE() "
        "AND table_name='rs_disks' AND column_name='accepts_new_groups'",
        {}, columns);
    if (!status.ok() || !columns.empty()) return status;
    return session->Admin("ALTER TABLE rs_disks ADD accepts_new_groups TINYINT UNSIGNED NOT NULL DEFAULT 0");
  };
  const SchemaStep steps[] = {{[&] { return run(true); }, [&] { return run(false); }},
                              {add_eligibility, [&] { return run(false, true); }}};
  const SchemaPlan plan{"rootserver", steps};
  result = action == SchemaAction::Apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan);
  if (!result.ok()) return result;
  if (action == SchemaAction::Apply) {
    result = session->Begin();
    if (result.ok())
      result = session->Write(
          session->Postgres()
              ? "INSERT INTO rs_clusters(cluster_id,namespace_id) VALUES(?,?) ON CONFLICT(cluster_id) DO NOTHING"
              : "INSERT INTO rs_clusters(cluster_id,namespace_id) VALUES(?,?) "
                "ON DUPLICATE KEY UPDATE cluster_id=rs_clusters.cluster_id",
          {cluster_id_, cluster_id_});
    if (result.ok()) result = session->CheckAuthority();
    if (result.ok()) result = session->Commit();
    if (!result.ok()) return result;
  }
  SqlRows rows;
  result = session->Query("SELECT namespace_id FROM rs_clusters WHERE cluster_id=?", {cluster_id_}, rows);
  if (!result.ok()) return result;
  if (rows.empty()) return {Code::kNotFound, "cluster has not been provisioned with schema apply"};
  if (!rows.front()[0] || !kytestore::SystemUtil::ParseUnsigned(*rows.front()[0], namespace_id_) || !namespace_id_)
    return {Code::kCorruption, "invalid provisioned namespace"};
  return {};
}
}  // namespace kyte::root

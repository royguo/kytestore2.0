#include "store.h"
#include "kytestore/system_util.h"
#include <algorithm>

namespace kyte::root {
using metastore::MysqlRows;
using metastore::MysqlSession;
using kytestore::SystemUtil;

Result MysqlRootStore::StorageStatus(Result result) {
  // Only a successful lookup of an absent or expired disk authorizes a fresh registration.
  if (result.code == Code::kNotFound) result.code = Code::kUnavailable;
  return result;
}
Result MysqlRootStore::ReadClock(MysqlSession& db, uint64_t& now) {
  MysqlRows rows;
  auto status = db.Query("SELECT CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)", {}, rows);
  if (!status.ok()) return StorageStatus(std::move(status));
  if (rows.size() != 1 || !rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0], now))
    return {Code::kCorruption, "invalid membership clock"};
  return {};
}
uint64_t MysqlRootStore::Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t period) {
  // Only competing address changes enter this cache. Forgetting an observation can only delay takeover.
  std::lock_guard lock(mutex_);
  if (observations_.size() >= kMaxObservations && !observations_.contains(disk)) observations_.clear();
  auto& previous = observations_[disk];
  const auto now = SystemUtil::MonotonicMicros();
  if (previous.session != session || previous.renewals != renewals) previous = {session, renewals, now};
  const auto elapsed = now - previous.since;
  const auto duration = LeasePolicy::LeaseMicros(period);
  return elapsed > duration ? 0 : duration - elapsed + 1;
}
RootHeartbeatReply MysqlRootStore::Renew(MysqlSession& db, const ChunkServerReport& r, uint64_t session) {
  const auto& disk = r.disk_ids.front();
  MysqlRows rows;
  // Take the row lock before evaluating the database clock. A statement waiting for a lock
  // would otherwise use its statement-start NOW() to renew an already expired lease.
  auto status = db.Query("SELECT LOWER(HEX(node_id)),ip,port,session,heartbeat_sn,period_s FROM rs_disks WHERE disk_id=UNHEX(?) FOR UPDATE",
                         {disk}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (rows.empty()) return {{Code::kNotFound, "unregistered disk"}};
  const auto& row = rows.front();
  if (row[0] != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};
  uint64_t current = 0, previous_sn = 0, previous_period = 0;
  if (!row[3] || !row[4] || !row[5] || !SystemUtil::ParseUnsigned(*row[3], current) ||
      !SystemUtil::ParseUnsigned(*row[4], previous_sn) || !SystemUtil::ParseUnsigned(*row[5], previous_period))
    return {{Code::kCorruption, "invalid stored membership session"}};
  status = MembershipPolicy::CheckSession(session, current, row[1] == r.endpoint.ip && row[2] == std::to_string(r.endpoint.port));
  if (!status.ok()) return {status};
  status = MembershipPolicy::CheckHeartbeat(r, previous_sn, previous_period);
  if (!status.ok()) return {status};
  uint64_t changed = 0;
  status = db.Write("UPDATE rs_disks SET renewals=renewals+1,heartbeat_sn=?,period_s=?,"
                    "expires_us=CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)+? "
                    "WHERE disk_id=UNHEX(?) AND expires_us>=CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)",
                    {r.heartbeat_sn, r.interval_seconds, LeasePolicy::LeaseMicros(r.interval_seconds), disk}, &changed);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (!changed) return {{Code::kNotFound, "membership session expired"}};
  return {{}, session};
}
RootHeartbeatReply MysqlRootStore::Register(MysqlSession& db, const ChunkServerReport& r) {
  const auto& disk = r.disk_ids.front();
  // Serialize arrivals for this node, including insertion of a previously unseen sibling.
  auto status = db.Write("INSERT INTO rs_nodes VALUES(UNHEX(?)) ON DUPLICATE KEY UPDATE node_id=rs_nodes.node_id", {r.node_id});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  MysqlRows rows;
  status = db.Query("SELECT session,LOWER(HEX(disk_id)) FROM rs_attempts WHERE attempt_id=UNHEX(?)", {r.attempt_id}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  if (!rows.empty()) {
    uint64_t receipt = 0;
    if (rows[0][1] != disk) return {{Code::kConflict, "registration attempt belongs to another disk"}};
    if (!rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0], receipt) || !receipt)
      return {{Code::kCorruption, "invalid registration receipt"}};
    return Renew(db, r, receipt);
  }
  status = db.Query("SELECT LOWER(HEX(node_id)) FROM rs_disks WHERE disk_id=UNHEX(?) FOR UPDATE", {disk}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  const bool known = !rows.empty();
  if (known && rows[0][0] != r.node_id) return {{Code::kConflict, "disk belongs to another node"}};

  // The node index limits the scan to siblings. Renewals and endpoint replacement lock the same disk rows.
  status = db.Query("SELECT LOWER(HEX(disk_id)),session,renewals,period_s,expires_us FROM rs_disks "
                    "WHERE node_id=UNHEX(?) AND session<>0 AND (ip<>? OR (disk_id=UNHEX(?) AND port<>?)) FOR UPDATE",
                    {r.node_id, r.endpoint.ip, disk, uint64_t(r.endpoint.port)}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  uint64_t now = 0, wait = 0;
  if (!rows.empty()) {
    status = ReadClock(db, now);
    if (!status.ok()) return {status};
  }
  for (const auto& row : rows) {
    uint64_t token, seq, period, expiry;
    if (!row[0] || !row[1] || !row[2] || !row[3] || !row[4] || !SystemUtil::ParseUnsigned(*row[1],token) ||
        !SystemUtil::ParseUnsigned(*row[2],seq) || !SystemUtil::ParseUnsigned(*row[3],period) ||
        !SystemUtil::ParseUnsigned(*row[4],expiry) || !token || !period || period > LeasePolicy::kMaxIntervalSeconds)
      return {{Code::kCorruption, "invalid incumbent membership"}};
    wait = std::max(wait, Observe(*row[0], token, seq, period));
    if (expiry >= now) wait = std::max(wait, expiry - now + 1);
  }
  if (wait) return {{Code::kBusy,"previous endpoint has a live or unconfirmed lease"},0,wait};
  // Keep permanent disk bindings. NULL endpoint columns release the unique reverse route.
  for (const auto& row : rows) {
    status = db.Write("UPDATE rs_disks SET session=0,ip=NULL,port=NULL WHERE disk_id=UNHEX(?)", {*row[0]});
    if (!status.ok()) return {StorageStatus(std::move(status))};
  }
  status = db.Write("UPDATE rs_disks SET session=0,ip=NULL,port=NULL WHERE ip=? AND port=? AND disk_id<>UNHEX(?)",
                    {r.endpoint.ip, uint64_t(r.endpoint.port), disk});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  status = db.Write("INSERT INTO rs_attempts(attempt_id,disk_id) VALUES(UNHEX(?),UNHEX(?))", {r.attempt_id, disk});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  status = db.Query("SELECT LAST_INSERT_ID()", {}, rows);
  if (!status.ok()) return {StorageStatus(std::move(status))};
  uint64_t token = 0;
  if (rows.size()!=1 || !rows[0][0] || !SystemUtil::ParseUnsigned(*rows[0][0],token) || !token)
    return {{Code::kCorruption,"invalid assigned session"}};
  const auto duration = LeasePolicy::LeaseMicros(r.interval_seconds);
  if (known)
    status = db.Write("UPDATE rs_disks SET ip=?,port=?,session=?,renewals=1,heartbeat_sn=?,period_s=?,"
                      "expires_us=CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)+? WHERE disk_id=UNHEX(?)",
                      {r.endpoint.ip, uint64_t(r.endpoint.port), token, r.heartbeat_sn, r.interval_seconds, duration, disk});
  else
    status = db.Write("INSERT INTO rs_disks(ip,port,session,renewals,heartbeat_sn,period_s,expires_us,disk_id,node_id) "
                      "VALUES(?,?,?,1,?,?,CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)+?,UNHEX(?),UNHEX(?))",
                      {r.endpoint.ip, uint64_t(r.endpoint.port), token, r.heartbeat_sn, r.interval_seconds, duration, disk, r.node_id});
  if (!status.ok()) return {StorageStatus(std::move(status))};
  return {{}, token};
}
RootHeartbeatReply MysqlRootStore::Report(const ChunkServerReport& report, uint64_t session) {
  auto status = MembershipPolicy::Validate(report);
  if (!status.ok()) return {status};
  if (!session && report.attempt_id.empty()) return {{Code::kInvalidArgument, "registration requires attempt_id"}};
  std::unique_ptr<MysqlSession> db;
  status = pool_.Acquire(db);
  if (status.ok() && !session) status = db->Write("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
  if (status.ok()) status = db->Begin();
  if (!status.ok()) return {StorageStatus(std::move(status))};
  auto reply = session ? Renew(*db, report, session) : Register(*db, report);
  if (reply.status.code == Code::kAlreadyExists) return {{Code::kBusy, "concurrent membership claim; retry"}};
  if (!reply.status.ok()) return reply;
  status = db->Commit();
  return status.ok() ? reply : RootHeartbeatReply{StorageStatus(std::move(status))};
}
Result MysqlRootStore::Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint, uint64_t timeout_us) const {
  if (!timeout_us) return {Code::kDeadlineExceeded, "membership resolution deadline expired"};
  if (!SystemUtil::ValidStorageId(node) || !SystemUtil::ValidStorageId(disk)) return {Code::kInvalidArgument,"invalid node or disk ID"};
  std::unique_ptr<MysqlSession> db;
  auto result = pool_.Acquire(db);
  if (!result.ok()) return StorageStatus(std::move(result));
  MysqlRows rows;
  result = db->Query("SELECT ip,port,(session<>0 AND expires_us>=CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)) "
                     "FROM rs_disks WHERE disk_id=UNHEX(?) AND node_id=UNHEX(?)", {disk,node}, rows);
  if (!result.ok()) return StorageStatus(std::move(result));
  if (rows.empty()) return {Code::kNotFound,"unknown disk on node"};
  if (rows[0][2] != "1") return {Code::kUnavailable,"disk has no live endpoint"};
  uint64_t port;
  if (!rows[0][0] || !rows[0][1] || !SystemUtil::ParseUnsigned(*rows[0][1],port) || !port || port>UINT16_MAX)
    return {Code::kCorruption,"invalid stored route"};
  endpoint = {*rows[0][0],static_cast<uint16_t>(port)};
  return {};
}
}  // namespace kyte::root

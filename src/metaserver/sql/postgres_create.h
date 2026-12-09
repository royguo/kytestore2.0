#pragma once

#include "common/io_deadline.h"
#include "metaserver/store.h"
#include "metastore/sql.h"

namespace kyte::meta::sql {
// The procedure owns the SQL transaction boundary. MS continues to own record encoding and conflict decisions.
class PostgresCreate {
 public:
  static metastore::Result Install(metastore::SqlSession&);
  static metastore::Result Verify(metastore::SqlSession&);
  static metastore::Result Insert(metastore::SqlSession&, uint64_t cluster_id, const BlobCreateRows&,
                                  const v2::local::IoDeadline&, bool& inserted);

 private:
  static const std::string& Body();
};
}  // namespace kyte::meta::sql

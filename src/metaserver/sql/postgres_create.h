#pragma once

#include "kyte/io_deadline.h"
#include "kyte/meta/store.h"
#include "kyte/metastore/sql.h"

namespace kyte::meta::sql {
// The procedure owns the SQL transaction boundary. MS continues to own record encoding and conflict decisions.
class PostgresCreate {
 public:
  static metastore::Result Install(metastore::SqlSession&);
  static metastore::Result Verify(metastore::SqlSession&);
  static metastore::Result Insert(metastore::SqlSession&, uint64_t ns, const BlobCreateRows&,
                                  const v2::local::IoDeadline&, bool& inserted);

 private:
  static const std::string& Body();
};
}  // namespace kyte::meta::sql

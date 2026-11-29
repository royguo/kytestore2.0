#pragma once

#include "kyte/metastore/sql.h"

namespace kyte::metastore {
// Derive PostgreSQL DDL and catalog verification from the same ordered column and index contract as MySQL.
class PgSchema {
 public:
  static Result Ensure(SqlSession&, const SqlTable&);
  static Result Verify(SqlSession&, const SqlTable&);

 private:
  struct Column {
    std::string type;   // PostgreSQL format_type spelling, including numeric precision.
    std::string check;  // Validated range or byte-length predicate in PostgreSQL catalog spelling.
  };
  static Column Describe(const SqlColumn&);
  static std::string IndexName(const SqlTable&, const SqlIndex&);
};
}  // namespace kyte::metastore

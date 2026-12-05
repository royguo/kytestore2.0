#pragma once

#include <cassert>
#include <deque>
#include <functional>
#include <stdexcept>

#include "metastore/sql.h"

namespace kytestore::tests::scripted_sql {
using namespace kyte::metastore;

// A strict, ordered script at the SQL lease boundary. Tests provide result rows, affected counts or failures.
class Session final : public SqlSession {
 public:
  explicit Session(bool postgres = true) : postgres_(postgres) {}
  ~Session() override { assert(steps_.empty()); }

  void Expect(std::string_view fragment, SqlRows rows = {}, Result result = {}, uint64_t affected = 1) {
    steps_.push_back({std::string(fragment), std::move(rows), std::move(result), affected});
  }
  bool Postgres() const noexcept override { return postgres_; }
  Result QueryBound(std::string_view sql, std::span<const SqlParam>, SqlRows& out) override {
    auto step = Take(sql);
    out = std::move(step.rows);
    return step.result;
  }
  Result WriteReturning(std::string_view sql, SqlParams args, SqlRows& out) override {
    return QueryBound(sql, args, out);
  }
  Result WriteBound(std::string_view sql, std::span<const SqlParam> args, uint64_t* affected) override {
    auto step = Take(sql);
    if (observe_write) observe_write(args);
    if (affected && step.result.ok()) *affected = step.affected;
    return step.result;
  }
  Result Admin(std::string_view sql) override { return Take(sql).result; }
  Result Savepoint() override { return Take("SAVEPOINT").result; }
  Result RollbackToSavepoint() override { return Take("ROLLBACK TO").result; }
  Result Begin(Isolation) override {
    assert(!transaction_);
    transaction_ = true;
    return {};
  }
  Result Commit() override {
    assert(transaction_);
    transaction_ = false;
    return {};
  }
  Result Rollback() override { return Commit(); }
  void Discard() noexcept override { discarded = true; }
  bool InTransaction() const noexcept override { return transaction_; }
  Result CheckAuthority() override { return Take("authority").result; }
  Result CheckAuthority(const SqlRows&) override { return CheckAuthority(); }

  std::function<void(std::span<const SqlParam>)> observe_write;  // Inspect borrowed parameters before the call returns.
  bool discarded = false;                                        // Whether the caller retired this lease.
 private:
  struct Step {
    std::string fragment;  // Required SQL fragment in the next operation.
    SqlRows rows;          // Rows returned by a query.
    Result result;         // Status returned to the caller.
    uint64_t affected;     // Acknowledged write count.
  };
  Step Take(std::string_view sql) {
    if (steps_.empty() || sql.find(steps_.front().fragment) == sql.npos)
      throw std::logic_error("unexpected SQL: " + std::string(sql));
    auto step = std::move(steps_.front());
    steps_.pop_front();
    return step;
  }
  const bool postgres_;
  bool transaction_ = false;
  std::deque<Step> steps_;
};
}  // namespace kytestore::tests::scripted_sql

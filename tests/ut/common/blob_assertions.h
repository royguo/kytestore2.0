#pragma once

#include <chrono>
#include <cstdlib>
#include <future>
#include <stdexcept>
#include <utility>

#include "blob_test_client.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore::tests::blob_assertions {
inline void Require(bool condition, std::string_view message) {
  if (!condition) throw std::runtime_error(std::string(message));
}

inline void Check(Status status, std::string_view operation) {
  if (!status.ok())
    throw std::runtime_error(std::string(operation) + " code=" + kytestore_status_label(status.code) +
                             " cause=" + kytestore_status_label(status.cause_code) + " detail=" + status.message);
}

class Completion final : public BlobCompletion {
 public:
  void Done(Status result) noexcept override {
    // A second delivery fails the test even if it happens after the waiter resumes.
    promise_.set_value(std::move(result));
  }
  Status Wait() {
    auto future = promise_.get_future();
    // Borrowed buffers and callback must survive until completion.
    if (future.wait_for(std::chrono::seconds(15)) != std::future_status::ready) std::abort();
    return future.get();
  }

 private:
  std::promise<Status> promise_;
};

inline Status ReadExactlyOnce(BlobHandle& handle, size_t at, std::string_view expected, bool async) {
  std::string out(expected.size(), '?');
  size_t got = 0;
  Status s;
  if (async) {
    Completion done;
    s = handle.PReadAsync(at, out.data(), out.size(), got, done);
    if (s.ok()) s = done.Wait();
  } else {
    s = handle.PRead(at, out.data(), out.size(), got);
  }
  return CheckReadback(std::move(s), out, got, expected);
}

inline void ReadExactly(BlobHandle& handle, size_t at, std::string_view expected, bool async) {
  Check(ReadExactlyOnce(handle, at, expected, async), "PRead");
}
}  // namespace kytestore::tests::blob_assertions

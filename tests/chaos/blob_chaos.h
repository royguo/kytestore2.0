#pragma once

#include <chrono>
#include <cstdlib>
#include <future>
#include <random>
#include <stdexcept>

#include "kytestore/sdk.h"

namespace kytestore::chaos {
inline void Require(bool condition, std::string_view message) {
  if (!condition) throw std::runtime_error(std::string(message));
}

inline void Check(Status status, std::string_view operation) {
  if (!status.ok())
    throw std::runtime_error(std::string(operation) + " code=" + kytestore_status_label(status.code) +
                             " cause=" + kytestore_status_label(status.cause_code));
}

inline std::string Payload(uint64_t seed, size_t bytes) {
  std::mt19937_64 random(seed);
  std::string data(bytes, '\0');
  for (auto& c : data) c = static_cast<char>(random() >> 56);
  return data;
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

inline void ReadExactly(BlobHandle& handle, size_t at, std::string_view expected, bool async) {
  std::string out(expected.size(), '?');
  size_t got = 0;
  if (async) {
    Completion done;
    Check(handle.PReadAsync(at, out.data(), out.size(), got, done), "submit PRead");
    Check(done.Wait(), "complete PRead");
  } else {
    Check(handle.PRead(at, out.data(), out.size(), got), "PRead");
  }
  Require(got == expected.size() && out == expected, "successful PRead returned different bytes or length");
}
}  // namespace kytestore::chaos

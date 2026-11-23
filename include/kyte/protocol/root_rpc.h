#pragma once

#include "kyte/root/membership.h"

namespace kyte::root {
// One request and one reply per TCP connection. Frames are bounded and zero padded.
class RootWire {
 public:
  static constexpr size_t kBytes = 384;
  using Frame = std::array<char, kBytes>;
  struct Request { enum Op { Report, Resolve } op; ChunkServerReport report; uint64_t session = 0; };
  struct Reply { RootHeartbeatReply heartbeat; ChunkServerEndpoint endpoint; };
  static Result Encode(const Request&, Frame&);
  static Result Decode(const Frame&, Request&);
  static void Encode(const Reply&, Frame&);
  static Result Decode(const Frame&, Reply&);
 private:
  static constexpr std::string_view kPrefix = "KRS1";
  using Fields = std::array<std::string_view, 10>;
  static size_t Split(const Frame&, Fields&);
  static void Finish(const std::string&, Frame&);
};
}  // namespace kyte::root

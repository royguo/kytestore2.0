#pragma once

#include <span>

#include "kyte/protocol/control_frame.h"
#include "kyte/root/membership.h"

namespace kyte::root {
// One request and one reply per TCP connection. Frames are bounded and zero padded.
class RootWire : public protocol::ControlFrame {
 public:
  struct Request {
    enum Op { Report, Resolve, List, Discover, PublishMeta } op{};
    ChunkServerReport report;
    uint64_t session = 0;
    DiskPage page{};
    uint64_t namespace_id = 0;
    MetaServerReport meta{};
    ChunkServerEndpoint after{};
  };
  struct Reply {
    RootHeartbeatReply heartbeat;
    ChunkServerEndpoint endpoint;
    size_t count = 0;
    uint64_t namespace_id = 0;
  };
  static std::span<char> PageBytes(std::span<Frame> frames) {
    return {reinterpret_cast<char*>(frames.data()), frames.size_bytes()};
  }
  static Result Encode(const Request&, Frame&);
  static Result Decode(const Frame&, Request&);
  static void Encode(const LiveDisk&, Frame&);
  static Result Decode(const Frame&, LiveDisk&);
  static void Encode(const ChunkServerEndpoint&, Frame&);
  static Result Decode(const Frame&, ChunkServerEndpoint&);
  static void Encode(const Reply&, Frame&);
  static Result Decode(const Frame&, Reply&);

 private:
  static constexpr std::string_view kPrefix = "KRS5";
};
}  // namespace kyte::root

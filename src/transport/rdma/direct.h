#pragma once
#include <photon/net/socket.h>

#include <array>
#include <span>

#include "common/io_deadline.h"
#include "common/memory/dma_mapping.h"
#include "protocol/chunk_rpc.h"

struct ibv_mr;
namespace kytestore::wire::rdma {
struct RemoteRange {
  uint64_t address;  // Start address in the requesting SDK's virtual address space.
  uint32_t length;   // Accessible logical bytes starting at address.
  uint32_t key;      // Remote key scoped to the connected PD and this RPC.
};
class Descriptor {
 public:
  using Bytes = std::array<unsigned char, FrameCodec::kMaxDirectRanges * 16 + 4>;
  static size_t Size(unsigned count) { return count * 16 + 4; }
  void Encode(const Header& header, Bytes& out) const;
  bool Decode(const Header& header, const Bytes& in, unsigned count, uint64_t length);
  std::array<RemoteRange, FrameCodec::kMaxDirectRanges> ranges;  // Only the first count entries are populated.
  unsigned count = 0;                                            // Number of ordered business buffers in this RPC.
};
class Connection;
// The lane owns one exposed payload at a time. A verified final response releases the keys. An early exit
// destroys the QP before releasing keys, including when the lane itself closes during response validation.
class Exposure : public Descriptor {
 public:
  Exposure() = default;
  Exposure(const Exposure&) = delete;
  ~Exposure();
  bool Prepare(photon::net::ISocketStream* socket, std::span<const iovec> buffers, bool append);
  void Publish() { published_ = true; }
  void Confirm() { published_ = false; }

 private:
  friend class Connection;
  void Release();
  Connection* connection_ = nullptr;
  std::array<ibv_mr*, FrameCodec::kMaxDirectRanges> regions_;
  bool published_ = false;
};

struct RemoteCursor {
  const Descriptor& descriptor;  // Validated range list retained by the enclosing RPC.
  unsigned index = 0;            // Current remote range.
  uint32_t offset = 0;           // Next logical byte in that range.
};
enum class Placement { Complete, Inline, Failed };
bool SupportsDirect(photon::net::ISocketStream* socket, bool append);
bool Eligible(photon::net::ISocketStream* socket, size_t bytes, bool append);
}  // namespace kytestore::wire::rdma

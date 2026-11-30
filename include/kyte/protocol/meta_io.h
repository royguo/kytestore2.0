#pragma once

#include "kyte/meta/record_format.h"
#include "kyte/protocol/control_socket.h"

namespace kyte::protocol {
// The fixed envelope bounds the binary body before allocation. The header and body
// have independent checksums. Replies echo the request identity across MS failover.
class MetaIoWire {
 public:
  enum class Op : uint8_t {
    Session,
    Renew,
    EndSession,
    OpenRead,
    GetChunks,
    Stat,
    OpenWrite,
    PrepareChunkGroup,
    CommitChunkGroup,
    Checkin,
    Close,
    RepairTopology,
    WatchInstallation,
    MaintenanceMetrics,
    RequestChunkCheck,
    AuthorizeInstall,
    ListNames,
    HardLink,
    Rename,
    Unlink,
    DeleteBlob,
    QueryOperation,
    Sync,
    Truncate,
    FTruncate,
    ConfirmSync,
    RefreshReadMap,
    ListBlobs,
    RefillGroups,
    CloseHandle,
    DiskSeals
  };
  struct Header {
    Op op{};                  // Metadata data-path opcode.
    uint64_t scope = 0;       // Namespace on the wire.
    uint64_t timeout_us = 0;  // Remaining RPC budget in microseconds.
    meta::OperationId id{};   // Stable control operation ID.
    uint32_t size = 0;        // Serialized body size in bytes.
    uint32_t crc = 0;         // CRC32C of the serialized body, checked separately from the header CRC.
  };
  static constexpr size_t kMaxBody = meta::RecordFormat::kMaxBytes;
  static bool Mutation(Op op) {
    return op != Op::MaintenanceMetrics && op != Op::RepairTopology && op != Op::Checkin && op != Op::Renew &&
           op != Op::OpenRead && op != Op::GetChunks && op != Op::Stat && op != Op::ListNames &&
           op != Op::QueryOperation && op != Op::ConfirmSync && op != Op::RefreshReadMap && op != Op::ListBlobs;
  }
  // Two length-prefixed identities, disk session, entry count and six 64-bit fields per decision.
  static constexpr size_t kMaxDiskSealBytes =
      3 * sizeof(uint32_t) + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX + sizeof(uint64_t) +
      kytestore::protocol::kDiskSealReport * kytestore::protocol::kDiskSealBytes;
  static bool Matches(const ControlFrame::Frame& frame);
  static void Encode(Header, std::string_view, ControlFrame::Frame&);
  static bool Decode(const ControlFrame::Frame&, Header&);
  static bool Receive(int fd, const Header&, std::string&, const v2::local::IoDeadline&);
  // One RPC transfers a committed snapshot. Block zero shares the status frame.
  static bool SendReadMap(int fd, const Header&, const meta::BlobReadMap&, const v2::local::IoDeadline&);
  static kytestore::client::Result ReceiveReadMap(int fd, const Header&, meta::RowReader& first, meta::BlobId expected,
                                                  meta::BlobReadMap&, const v2::local::IoDeadline&,
                                                  kytestore::memory::InstanceBudget::Lease* retained = nullptr);

 private:
  // Version 13 adds writer Close assignments and disk-authored Seal receipts.
  static constexpr std::string_view kMagic = "KBI13";
};
}  // namespace kyte::protocol

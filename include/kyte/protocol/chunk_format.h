#pragma once
#include <algorithm>
#include <cstring>

#include "kyte/protocol/metadata_encoding.h"

namespace kyte::v2::local {
class ChunkFormat {
 public:
  static constexpr uint64_t DataPages(uint64_t length) {
    return length / kPayloadBytes + (length % kPayloadBytes != 0);
  }
  static constexpr uint64_t StorageBytes(uint64_t length) { return (DataPages(length) + 2) * kPageBytes; }
  // Leave addressable space for one full request starting at capacity and a footer.
  static constexpr uint64_t kMaxCapacity =
      (uint64_t(INT64_MAX) / kPageBytes - 2) * kPayloadBytes - KYTESTORE_IO_HARD_LIMIT;
  static constexpr bool ValidExtent(uint64_t capacity, uint64_t length) {
    return capacity && capacity <= kMaxCapacity && length <= capacity + KYTESTORE_IO_HARD_LIMIT;
  }
  inline static constexpr char kFooterMagic[] = "KYTE-SEALED-1";
  inline static constexpr uint64_t kChunkFormat = 8;
  // Bind a full page, including its write sequence, to its logical address.
  // The caller supplies the expected identity, so a CRC-valid misplaced page
  // cannot be accepted at another Chunk or page index.
  static uint32_t PageCrc(const Page& page, uint64_t id, uint64_t unique_id, uint64_t index) {
    std::array<char, 32> context{};
    const uint64_t fields[] = {kChunkFormat, id, unique_id, index};
    for (size_t slot = 0; slot < std::size(fields); ++slot)
      MetadataEncoding::Put(context.data() + slot * sizeof(uint64_t), fields[slot]);
    return ExtendCrc32c(Crc32c({context.data(), context.size()}),
                        {reinterpret_cast<const char*>(page.data()) + 4, page.size() - 4});
  }
  static void Put64(Page& page, size_t offset, uint64_t value) {
    MetadataEncoding::Put(reinterpret_cast<char*>(page.data() + offset), value);
  }
  static uint64_t Get64(const Page& page, size_t offset) {
    return MetadataEncoding::Get(reinterpret_cast<const char*>(page.data() + offset));
  }
  static uint32_t StoredCrc(const Page& page) {
    return static_cast<uint32_t>(MetadataEncoding::Get(reinterpret_cast<const char*>(page.data()), 4));
  }
  static uint64_t WriteSeqSn(const Page& page) { return Get64(page, kPageWriteSeqOffset); }
  static void FinishFooter(Page& page) {
    const auto crc = Crc32c({reinterpret_cast<const char*>(page.data()) + 4, page.size() - 4});
    MetadataEncoding::Put(reinterpret_cast<char*>(page.data()), crc, 4);
  }
  static bool HasFooterMagic(const Page& page) {
    return std::memcmp(page.data() + 8, kFooterMagic, sizeof(kFooterMagic)) == 0;
  }
  static bool FooterValid(const Page& page, uint64_t id, const ChunkState& state) {
    if (StoredCrc(page) != Crc32c({reinterpret_cast<const char*>(page.data()) + 4, page.size() - 4}) ||
        !HasFooterMagic(page) || Get64(page, 32) != kChunkFormat || Get64(page, 40) != id ||
        Get64(page, 48) != state.length || Get64(page, 56) != state.seal_time || Get64(page, 64) != state.unique_id)
      return false;
    for (size_t i = 4; i < 8; ++i)
      if (page[i] != std::byte{0}) return false;
    for (size_t i = 8 + sizeof(kFooterMagic); i < 32; ++i)
      if (page[i] != std::byte{0}) return false;
    for (size_t i = 72; i < page.size(); ++i)
      if (page[i] != std::byte{0}) return false;
    return true;
  }
  // The footer occupies the page after the data extent (file) or the final
  // reserved slot (spdk blob). Validate all fields before changing the directory.
  static bool RecoverSeal(const Page& page, uint64_t id, uint64_t min_pages, uint64_t max_pages, ChunkState& state) {
    ChunkState sealed{Get64(page, 48), ChunkStatus::Sealed, Get64(page, 56)};
    sealed.unique_id = state.unique_id;
    const uint64_t pages = DataPages(sealed.length);
    if (pages < min_pages || pages > max_pages || !FooterValid(page, id, sealed)) return false;
    state.ObserveTransition(ChunkStatus::Sealed);
    state.length = sealed.length;
    state.seal_time = sealed.seal_time;
    return true;
  }
  static bool DataPageValid(const Page& page, uint64_t id, uint64_t unique_id, uint64_t index, size_t& used) {
    used = UsedBytes(page);
    return !InvalidDataFields(page, used, used) && StoredCrc(page) == PageCrc(page, id, unique_id, index);
  }
  static Page MakeFooter(uint64_t id, uint64_t unique_id, uint64_t length, uint64_t seal_time) {
    Page page{};
    std::memcpy(page.data() + 8, kFooterMagic, sizeof(kFooterMagic));
    Put64(page, 32, kChunkFormat);
    Put64(page, 40, id);
    Put64(page, 48, length);
    Put64(page, 56, seal_time);
    Put64(page, 64, unique_id);
    FinishFooter(page);
    return page;
  }
  static void EncodePage(uint64_t id, uint64_t unique_id, uint64_t index, std::size_t used, uint64_t write_seq_sn,
                         Page& page) {
    MetadataEncoding::Put(reinterpret_cast<char*>(page.data() + 4), used, 2);
    Put64(page, kPageWriteSeqOffset, write_seq_sn);
    MetadataEncoding::Put(reinterpret_cast<char*>(page.data()), PageCrc(page, id, unique_id, index), 4);
  }
  static Result ValidatePage(const Page& page, uint64_t id, uint64_t unique_id, uint64_t index,
                             std::size_t expected_size) {
    if (StoredCrc(page) != PageCrc(page, id, unique_id, index))
      return {Code::kCrcFailed, "page CRC32C or logical address mismatch: page=" + std::to_string(index)};
    if (const char* error = InvalidDataFields(page, UsedBytes(page), expected_size)) return {Code::kInvalidPage, error};
    return {};
  }
  static Result ValidateReadOnlyPage(const Page& page, uint64_t id, uint64_t unique_id, uint64_t index,
                                     size_t required) {
    const size_t used = UsedBytes(page);
    auto checked = ValidatePage(page, id, unique_id, index, used);
    if (checked.ok() && used < required) return {Code::kInvalidPage, "requested bytes exceed validated page payload"};
    return checked;
  }
  // A seal decision may cut through a previously written page. Verify the full
  // physical CRC in both cases, but allow bytes past the decided logical EOF.
  static Result ValidateLogicalPage(const Page& page, uint64_t id, const ChunkState& state, uint64_t index,
                                    size_t visible_bytes) {
    if (state.target.revision && visible_bytes < kPayloadBytes)
      return ValidateReadOnlyPage(page, id, state.unique_id, index, visible_bytes);
    return ValidatePage(page, id, state.unique_id, index, visible_bytes);
  }
  static bool ZeroPage(const Page& page) {
    return std::all_of(page.begin(), page.end(), [](auto b) { return b == std::byte{0}; });
  }

 private:
  static size_t UsedBytes(const Page& page) {
    return MetadataEncoding::Get(reinterpret_cast<const char*>(page.data() + 4), 2);
  }
  static const char* InvalidDataFields(const Page& page, size_t used, size_t expected) {
    if (!WriteSeqSn(page)) return "zero data page write sequence";
    if (!used || used > kPayloadBytes || used != expected)
      return "page valid length does not match the requested data extent";
    // Check canonical padding even when a malformed writer recomputed its CRC.
    for (size_t i = kHeaderBytes + used; i < page.size(); ++i)
      if (page[i] != std::byte{0}) return "nonzero page padding";
    return nullptr;
  }
};
}  // namespace kyte::v2::local

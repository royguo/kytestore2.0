#include <photon/photon.h>
#include <spdk/blob.h>

#include <algorithm>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <string_view>

#include "kyte/protocol/chunk_format.h"
#include "kyte/protocol/spdk_mapping.h"
#include "spdk_benchmark_access.h"

namespace kytestore::experiments {
using namespace kyte::v2::local;

class BlobOverwriteProbe {
 public:
  static void Run(const char* image, const char* disk_id, std::string_view mode) {
    constexpr uint64_t id = 73;
    SpdkChunkOptions options;
    options.device = SpdkChunkOptions::Device::Aio;
    options.address = image;
    options.disk_id = disk_id;
    options.chunk_bytes = 1ULL << 20;
    PhotonSpdkChunkFS fs;
    Check(fs.Initialize(options));
    {
      detail::SpdkBenchAccess::Pin pin;
      Check(detail::SpdkBenchAccess::PinBlob(fs, id, pin));
      std::cout << "blob_id=" << spdk_blob_get_id(pin.get()) << " clusters=" << spdk_blob_get_num_clusters(pin.get())
                << std::endl;
      const void* mapping = nullptr;
      size_t length = 0;
      uint64_t mapped_id = 0, unique_id = 0;
      if (spdk_blob_get_xattr_value(pin.get(), SpdkMappingFormat::kRecordAttr, &mapping, &length) ||
          length != sizeof(SpdkMappingFormat::Record) ||
          !SpdkMappingFormat::Decode(static_cast<const char*>(mapping), mapped_id, unique_id) || mapped_id != id)
        throw std::runtime_error("invalid spdk blob identity");
      size_t eof = 4 * kPayloadBytes + 77;
      if (mode == "aligned") {
        WriteAt(fs, id, unique_id, eof, 4096, 8192, std::byte{'X'});
        WriteAt(fs, id, unique_id, eof, 8192, 13, std::byte{'Y'});
        WriteAt(fs, id, unique_id, eof, 16384, 13, std::byte{'Z'});
      } else if (mode == "byte-offset") {
        WriteAt(fs, id, unique_id, eof, kPayloadBytes - 1, 2, std::byte{'y'});
        WriteAt(fs, id, unique_id, eof, 23, 1, std::byte{'x'});
        WriteAt(fs, id, unique_id, eof, 2 * kPayloadBytes, kPayloadBytes, std::byte{'F'});
        WriteAt(fs, id, unique_id, eof, 4 * kPayloadBytes + 13, 5, std::byte{'t'});
        WriteAt(fs, id, unique_id, eof, eof - 2, 5, std::byte{'s'});
        WriteAt(fs, id, unique_id, eof, eof, 2 * kPayloadBytes + 9, std::byte{'a'});
        WriteAt(fs, id, unique_id, eof, 600001, 1, std::byte{'g'});
        WriteAt(fs, id, unique_id, eof, 900003, 0, std::byte{});
      } else if (mode != "inspect") {
        PageBuffer pages;
        Check(fs.AcquirePages(4, pages));
        Check(fs.ReadPages(id, 0, pages.pages()));
        for (size_t i = 0; i < 4; ++i) {
          Check(ChunkFormat::ValidatePage(pages.data[i], id, unique_id, i, kPayloadBytes));
          const auto& page = pages.data[i];
          if (!std::all_of(page.begin() + kHeaderBytes, page.end(),
                           [i](std::byte b) { return b == std::byte('A' + i); }))
            throw std::runtime_error("unexpected fixture contents");
        }
        auto write = [&](size_t index, size_t from, size_t bytes, std::byte value) {
          auto& page = pages.data[index];
          std::fill_n(page.begin() + kHeaderBytes + from, bytes, value);
          ChunkFormat::EncodePage(id, unique_id, index, kPayloadBytes, ChunkFormat::WriteSeqSn(page), page);
          Check(fs.WritePages(id, index, pages.pages().subspan(index, 1)));
        };
        if (mode == "overwrite") {
          write(1, 0, kPayloadBytes, std::byte{'X'});
          write(2, kPayloadBytes - 5, 5, std::byte{'Y'});
          write(3, 0, 8, std::byte{'Y'});
        } else {
          write(1, 0, kPayloadBytes, std::byte{'Z'});
          std::raise(SIGKILL);  // Between two separately submitted native writes.
          write(2, 0, kPayloadBytes, std::byte{'Z'});
        }
      }
    }
    Check(fs.Close());
  }

 private:
  struct PageIo {
    size_t reads = 0;    // Physical page reads observed.
    size_t writes = 0;   // Physical page writes observed.
    size_t batches = 0;  // Batched I/O submissions observed.
  };

  static void WriteAt(PhotonSpdkChunkFS& fs, uint64_t id, uint64_t unique_id, size_t& eof, size_t offset, size_t length,
                      std::byte value) {
    Check(kytestore::client::ValidateRange(offset, length));
    Check(kytestore::client::ValidatePayload(length));
    const auto capacity = fs.LogicalCapacity();
    if (offset > capacity || length > capacity - offset) throw std::invalid_argument("range exceeds fixture capacity");
    PageIo io;
    if (length) {
      size_t initialized = eof;
      const size_t first_page_start = offset - offset % kPayloadBytes;
      while (initialized < first_page_start) {
        const size_t batch_bytes = fs.BatchPages() * kPayloadBytes - initialized % kPayloadBytes;
        const size_t bytes = std::min(first_page_start - initialized, batch_bytes);
        WriteSpan(fs, id, unique_id, initialized, initialized, bytes, std::byte{}, io);
        initialized += bytes;
      }
      WriteSpan(fs, id, unique_id, initialized, offset, length, value, io);
      eof = std::max(eof, offset + length);
    }
    std::cout << "range offset=" << offset << " length=" << length << " pages=" << io.writes
              << " old_pages_read=" << io.reads << " write_batches=" << io.batches << '\n';
  }

  static void WriteSpan(PhotonSpdkChunkFS& fs, uint64_t id, uint64_t unique_id, size_t old_length, size_t offset,
                        size_t length, std::byte value, PageIo& io) {
    ChunkBuffer input;
    Check(fs.AcquireBuffer(offset, length, input));
    PageBuffer old;
    const size_t first = offset / kPayloadBytes;
    const size_t new_length = std::max(old_length, offset + length);
    uint64_t append_sn = 0;
    if (new_length > old_length) Check(fs.NextWriteSeqSn(append_sn));
    for (size_t i = 0; i < input.page_count; ++i) {
      const size_t index = first + i;
      const size_t page_start = index * kPayloadBytes;
      const size_t old_used = page_start < old_length ? std::min(kPayloadBytes, old_length - page_start) : 0;
      const size_t used = std::min(kPayloadBytes, new_length - page_start);
      auto& target = input.MutableAt(i);
      const auto view = input.Payload(i);
      auto* payload = target.data() + kHeaderBytes;
      const size_t start = reinterpret_cast<const std::byte*>(view.data()) - payload;
      const size_t end = start + view.size();
      const size_t prefix = std::min(start, old_used);
      uint64_t write_seq_sn = append_sn;
      if (old_used) {
        if (!old.data) Check(fs.AcquirePages(1, old));
        Check(fs.ReadPages(id, index, old.pages()));
        Check(ChunkFormat::ValidatePage(*old.data, id, unique_id, index, old_used));
        if (page_start + used <= old_length) write_seq_sn = ChunkFormat::WriteSeqSn(*old.data);
        const auto* source = old.data->data() + kHeaderBytes;
        std::copy_n(source, prefix, payload);
        if (end < old_used) std::copy(source + end, source + old_used, payload + end);
        ++io.reads;
      }
      std::fill(payload + prefix, payload + start, std::byte{});
      std::fill_n(payload + start, view.size(), value);
      std::fill(payload + used, target.data() + target.size(), std::byte{});
      ChunkFormat::EncodePage(id, unique_id, index, used, write_seq_sn, target);
    }
    size_t index = first;
    for (auto& block : input.blocks) {
      Check(fs.WritePages(id, index, block.pages()));
      index += block.count;
      io.writes += block.count;
      ++io.batches;
    }
  }

  static void Check(const Result& result) {
    if (!result.ok()) throw std::runtime_error(result.message);
  }
};
}  // namespace kytestore::experiments

int main(int argc, char** argv) {
  if (argc != 4) return 2;
  const std::string_view mode = argv[3];
  if (mode != "overwrite" && mode != "interrupt" && mode != "inspect" && mode != "aligned" && mode != "byte-offset")
    return 2;
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 1;
  int code = 0;
  try {
    kytestore::experiments::BlobOverwriteProbe::Run(argv[1], argv[2], mode);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    code = 1;
  }
  photon::fini();
  return code;
}

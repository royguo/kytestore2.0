#include <libaio.h>
#include <photon/photon.h>
#include <spdk/blob.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>

#include "chunkserver/spdk_chunk.h"
#include "protocol/chunk_format.h"

namespace kytestore::experiments {
using namespace kyte::v2::local;

// Observe one owner-thread write from the public spdk blob API to Linux io_submit.
class TailWritevProbe {
 public:
  inline static thread_local TailWritevProbe* active = nullptr;
  std::array<iovec, 4> parts{};
  int count = 0;

  void Observe(const iocb& io) {
    if (io.aio_lio_opcode != IO_CMD_PWRITEV) return;
    ++submissions_;
    aio_parts_ += io.u.v.nr;
    for (size_t i = 0; i < io.u.v.nr; ++i) {
      const auto& sent = io.u.v.vec[i];
      bytes_ += sent.iov_len;
      const auto* original = std::find_if(parts.data(), parts.data() + count,
                                          [&](const iovec& part) { return part.iov_base == sent.iov_base; });
      if (original != parts.data() + count) {
        ++original_addresses_;
        if (original->iov_len == sent.iov_len) ++original_parts_;
      }
    }
  }

  static void Run(const char* directory) {
    std::string path = std::string(directory) + "/kyte-tail-writev-XXXXXX";
    const int fd = mkstemp(path.data());
    if (fd < 0) throw std::runtime_error("could not create scratch AIO image");
    struct Scratch {
      const char* path;  // Private temporary directory used by this test.
      ~Scratch() { unlink(path); }
    } scratch{path.c_str()};
    const int sized = ftruncate(fd, 32 << 20);
    close(fd);
    if (sized) throw std::runtime_error("could not size scratch AIO image");
    SpdkChunkOptions options;
    options.device = SpdkChunkOptions::Device::Aio;
    options.address = path;
    options.format = true;
    options.disk_id = "00000000000000000000000000000031";
    PhotonSpdkChunkFS fs;
    Check(fs.Initialize(options));
    Check(fs.Create(kId, {64 << 10, true}, kId));
    {
      PageBuffer warm;
      Check(fs.AcquirePages(1, warm));
      warm.data->fill(std::byte{});
      Check(fs.WritePages(kId, 0, warm.pages()));
    }
    TailWritevProbe{}.Compare(fs, 2, 1, true, "split_tail");
    TailWritevProbe{}.Compare(fs, 4, 2, true, "split_tail_and_full_page");
    TailWritevProbe{}.Compare(fs, 6, 2, false, "two_aligned_pages");
    Check(fs.Close());
  }

 private:
  static constexpr uint64_t kId = 31;
  size_t submissions_ = 0, aio_parts_ = 0, original_addresses_ = 0, original_parts_ = 0, bytes_ = 0;

  static void Check(const Result& result) {
    if (!result.ok()) throw std::runtime_error(result.message);
  }

  void Compare(PhotonSpdkChunkFS& fs, uint64_t index, size_t pages, bool split, const char* name) {
    constexpr size_t prefix = 2048;
    PageBuffer old, fresh, expected, readback;
    Check(fs.AcquirePages(1, old));
    Check(fs.AcquirePages(2, fresh));
    Check(fs.AcquirePages(pages, expected));
    Check(fs.AcquirePages(pages, readback));
    old.data->fill(std::byte{'A'});
    fresh.data[0].fill(std::byte{'B'});
    auto& first = expected.data[0];
    first = fresh.data[0];
    std::copy_n(old.data->data() + kHeaderBytes, prefix, first.data() + kHeaderBytes);
    uint64_t write_seq_sn;
    Check(fs.NextWriteSeqSn(write_seq_sn));
    ChunkFormat::EncodePage(kId, kId, index, kPayloadBytes, write_seq_sn, first);
    if (split) {
      parts[count++] = {first.data(), kHeaderBytes};
      parts[count++] = {old.data->data() + kHeaderBytes, prefix};
      parts[count++] = {fresh.data->data() + kHeaderBytes + prefix, kPayloadBytes - prefix};
    } else {
      parts[count++] = {first.data(), kPageBytes};
    }
    if (pages == 2) {
      auto& second = fresh.data[1];
      second.fill(std::byte{'C'});
      ChunkFormat::EncodePage(kId, kId, index + 1, kPayloadBytes, write_seq_sn, second);
      expected.data[1] = second;
      parts[count++] = {second.data(), kPageBytes};
    }
    {
      active = this;
      struct Reset {
        ~Reset() { TailWritevProbe::active = nullptr; }
      } reset;
      Check(fs.WritePages(kId, index, expected.pages()));
    }
    Check(fs.ReadPages(kId, index, readback.pages()));
    for (size_t i = 0; i < pages; ++i) {
      Check(ChunkFormat::ValidatePage(readback.data[i], kId, kId, index + i, kPayloadBytes));
      if (readback.data[i] != expected.data[i]) throw std::runtime_error("readback differs from input");
    }
    if (submissions_ != 1 || bytes_ != pages * kPageBytes)
      throw std::runtime_error("unexpected image write count or length");
    std::cout << "case=" << name << " input_iov=" << count << " aio_writes=" << submissions_
              << " aio_iov=" << aio_parts_ << " original_addresses=" << original_addresses_
              << " original_iov=" << original_parts_ << " bytes=" << bytes_ << " readback=ok\n";
  }
};
}  // namespace kytestore::experiments

extern "C" void __real_spdk_blob_io_write(spdk_blob*, spdk_io_channel*, void*, uint64_t, uint64_t,
                                          spdk_blob_op_complete, void*);
extern "C" void __wrap_spdk_blob_io_write(spdk_blob* blob, spdk_io_channel* channel, void* data, uint64_t offset,
                                          uint64_t count, spdk_blob_op_complete cb, void* arg) {
  auto* probe = kytestore::experiments::TailWritevProbe::active;
  if (!probe) return __real_spdk_blob_io_write(blob, channel, data, offset, count, cb, arg);
  spdk_blob_io_writev(blob, channel, probe->parts.data(), probe->count, offset, count, cb, arg);
}

extern "C" int __real_io_submit(io_context_t, long, iocb**);
extern "C" int __wrap_io_submit(io_context_t ctx, long count, iocb** requests) {
  if (auto* probe = kytestore::experiments::TailWritevProbe::active)
    for (long i = 0; i < count; ++i) probe->Observe(*requests[i]);
  return __real_io_submit(ctx, count, requests);
}

int main(int argc, char** argv) {
  if (argc != 2 || photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 1;
  int rc = 0;
  try {
    kytestore::experiments::TailWritevProbe::Run(argv[1]);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    rc = 1;
  }
  photon::fini();
  return rc;
}

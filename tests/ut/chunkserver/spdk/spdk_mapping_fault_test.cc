#include <fcntl.h>
#include <photon/photon.h>
#include <unistd.h>

#include <cassert>
#include <filesystem>

#include "chunkserver/spdk_chunk.h"
#include "common/fault_injection.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::spdk_mapping_fault {
using namespace kyte::v2::local;
static void Once(const char* site) { kytestore::fault::Configure(119, {{site, 1000000, 0, 1, Code::kIoError}}); }
int Entry(int argc, char** argv) {
  assert(argc == 2 && photon::init(photon::INIT_EVENT_EPOLL, file_io_mock::Engine()) == 0);
  {
    SpdkChunkOptions options;
    options.device = SpdkChunkOptions::Device::Aio;
    options.address = (std::filesystem::path(argv[1]) / "mapping.img").string();
    options.device_bytes = 64ULL << 20;
    options.chunk_bytes = 1ULL << 20;
    options.format = true;
    options.handles.max_open_handles = 1;
    options.disk_id = std::string(32, 'd');
    options.node_id = std::string(32, 'a');
    int fd = ::open(options.address.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
    assert(fd >= 0 && ::ftruncate(fd, options.device_bytes) == 0 && ::close(fd) == 0);
    PhotonSpdkChunkFS fs;
    assert(fs.Initialize(options).ok() && fs.Initialize(options).code == Code::kConflict);
    fs.SetIdlePollUs(80);
    const ChunkCreateProfile profile{8192, false};
    const ChunkObjectKey empty{14, 115}, written{15, 116};
    assert(fs.VerifyGarbage(empty, true).ok());
    Once("spdk.create_header");
    assert(fs.Create(empty, profile, 115).code == Code::kIoError);
    kytestore::fault::Reset();
    assert(fs.SyncCreated(empty).code == Code::kNotFound);
    assert(fs.Create(empty, profile, 115).ok() && fs.Create(empty, profile, 115).code == Code::kAlreadyExists);
    assert(fs.VerifyGarbage(empty, true).ok());
    assert(fs.SyncCreated(empty).ok());
    assert(fs.Create(written, profile, 116).ok());
    Page bytes{};
    bytes[18] = std::byte{109};
    assert(fs.WritePage(written, 0, bytes).ok());
    assert(fs.VerifyGarbage(written, true).code == Code::kConflict && fs.VerifyGarbage(written, false).ok());
    Once("spdk.flush");
    assert(!fs.SyncData(written).ok());
    kytestore::fault::Reset();
    assert(fs.SyncData(written).ok());
    assert(fs.EnsureLength({77, 121}, 10).code == Code::kNotFound);
    assert(fs.EnsureLength(written, UINT64_MAX).code == Code::kLengthOverflow);
    assert(fs.EnsureLength(written, options.device_bytes * 2).code == Code::kNoSpace);
    Once("spdk.resize_sync");
    assert(fs.EnsureLength(written, 2U << 20).code == Code::kIoError);
    kytestore::fault::Reset();
    const auto grown = fs.GetIoResources().handles.estimated_bytes;
    Page back{};
    assert(fs.ReadPage(empty, 0, back).ok() && fs.GetIoResources().handles.estimated_bytes < grown);
    assert(fs.ReadPage(written, 0, back).ok() && fs.GetIoResources().handles.estimated_bytes == grown);
    Once("spdk.resize_sync");
    assert(fs.EnsureLength(written, 2U << 20).code == Code::kIoError);
    kytestore::fault::Reset();
    assert(fs.EnsureLength(written, 2U << 20).ok());
    assert(fs.ReadPage(written, 0, back).ok() && bytes == back);
    assert(fs.Trim(written, 17, kPageBytes).code == Code::kInvalidArgument);
    assert(fs.Trim(written, 0, kPageBytes).ok());
    assert(fs.ReadPage(written, 0, back).ok() && back == Page{});
    assert(fs.VerifyGarbage(written, true).code == Code::kConflict);  // Geometry changed even though the data are zero.
    Once("spdk.delete_flush");
    assert(!fs.Delete(written).ok());
    kytestore::fault::Reset();
    assert(fs.VerifyGarbage(written, true).ok() && fs.Delete(written).ok());
    assert(fs.Delete(empty).ok());
    assert(fs.Close().ok());
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::spdk_mapping_fault

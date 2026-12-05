#include "chunkserver/spdk_chunk.h"
#include "service/chunkserver_runner.h"
#include "service/store_identity.h"
#ifdef KYTE_IO_ENGINE_EXPERIMENTS
#include "chunkserver/file_chunk_fs.h"
extern "C" {
#include "module/bdev/uring/bdev_uring.h"
}
#endif

namespace kyte::v2::local {
Result ChunkFSFactory::Open(const ChunkServerConfig& config, DiskMetadataDirectory& identity, MetadataBudget& budget,
                            std::unique_ptr<ChunkFS>& output) {
  PhotonSpdkChunkFS::ImageOpener* opener = nullptr;
#ifdef KYTE_IO_ENGINE_EXPERIMENTS
  if (config.StoresChunksInFiles()) {
    auto files = std::make_unique<PhotonFileChunkFS>(identity, config);
    auto result = files->Ready();
    if (result.ok()) output = std::move(files);
    return result;
  }
  if (config.io_engine == ChunkIoEngine::SpdkUring) {
    opener = [](const char* name, const char* path, uint32_t block_size) {
      bdev_uring_opts device{};
      device.name = name;
      device.filename = path;
      device.block_size = block_size;
      return create_uring_bdev(&device) ? 0 : -EIO;
    };
  }
#endif
  auto options = config.spdk;
  options.node_id = identity.node_id();
  options.disk_id = identity.disk_id();
  auto backend = std::make_unique<PhotonSpdkChunkFS>(&budget);
  auto result = backend->Initialize(options, opener);
  if (result.ok()) output = std::move(backend);
  return result;
}
}  // namespace kyte::v2::local

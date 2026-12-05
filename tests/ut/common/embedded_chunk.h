#pragma once

#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <atomic>
#include <cassert>
#include <future>
#include <thread>

#include "chunkserver/chunk_journal.h"
#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "transport/photon_chunk.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests {
// The SDK owns its client workers. Give its test peer an independent RTC owner and private data directory.
class EmbeddedChunk {
 public:
  explicit EmbeddedChunk(const std::string& directory, std::string node = "unit-node") {
    std::promise<uint16_t> ready;
    auto bound = ready.get_future();
    worker_ = std::thread([this, directory, node = std::move(node), ready = std::move(ready)]() mutable {
      using namespace kyte::v2::local;
      assert(photon::init(photon::INIT_EVENT_EPOLL, file_io_mock::Engine()) == 0);
      {
        PhotonFileChunkFS disk(directory);
        assert(disk.Ready().ok());
        PhotonChunkJournal journal(directory, disk.disk_id());
        assert(journal.Ready().ok());
        MemoryLocalKV catalog;
        LocalChunkStore store(catalog, disk);
        store.SetLifecycle(&journal);
        PhotonChunkServerOptions options;
        options.node_id = node;
        options.disk_id = disk.disk_id();
        target_ = {options.node_id, options.disk_id};
        PhotonChunkServer server(store, options);
        assert(server.Start().ok());
        ready.set_value(server.port());
        while (!stopping_) {
          if (recover_ && catalog.HasPendingRecovery()) {
            const auto retry = ChunkRecovery::RetryPending(store, catalog, stopping_);
            assert(retry.ok() || retry.code == Code::kBusy);
          }
          photon::thread_usleep(1000);
        }
        server.Stop();
      }
      photon::fini();
    });
    port_ = bound.get();
  }
  ~EmbeddedChunk() {
    stopping_ = true;
    worker_.join();
  }
  const ChunkServerTarget& target() const { return target_; }
  void EnableRecovery() { recover_ = true; }
  uint16_t port() const { return port_; }

 private:
  std::atomic<bool> recover_{false};
  std::atomic<bool> stopping_{false};
  ChunkServerTarget target_;
  std::thread worker_;
  uint16_t port_;
};
}  // namespace kytestore::tests

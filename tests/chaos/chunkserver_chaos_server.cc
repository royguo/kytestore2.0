#include "chunkserver_chaos_server.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <optional>
#include <thread>

#include "kyte/chunkserver_runner.h"
#include "kytestore/fault_injection.h"
#include "kytestore/log.h"
#include "kytestore/memory_budget.h"
#include "kytestore/system_util.h"
#ifdef KYTE_HAS_SPDK
#include <spdk/bdev_module.h>
#include <spdk/thread.h>
extern "C" void __real_spdk_bdev_io_complete(spdk_bdev_io*, spdk_bdev_io_status);
#endif

extern "C" int __real_io_submit(io_context_t, long, iocb**);
extern "C" int __real_fsync(int);

namespace kytestore::chaos {
bool ChaosServer::IsImage(int fd) {
  struct stat st {};
  return image_inode && ::fstat(fd, &st) == 0 && st.st_dev == image_device && st.st_ino == image_inode;
}
int ChaosServer::Submit(io_context_t context, long count, iocb** requests) {
  if (count == 1 && IsImage(requests[0]->aio_fildes)) {
    client::Code code;
    if (requests[0]->aio_lio_opcode == IO_CMD_FSYNC && fault::Inject("aio.flush_submit_error", code))
      return code == client::Code::kBusy ? -EAGAIN : -EIO;
    const auto& request = *requests[0];
    const bool target =
        !read_offset || ((request.aio_lio_opcode == IO_CMD_PREAD || request.aio_lio_opcode == IO_CMD_PREADV) &&
                         uint64_t(request.u.c.offset) == *read_offset);
    if (target && read_offset && fault::Inject("aio.target_read_error", code))
      return code == client::Code::kIoTimeout ? -ETIMEDOUT : -EIO;
    if (target && fault::Inject("aio.hang", code)) return 1;  // Accepted with no CQE. Callback and DMA stay live.
    if (fault::Inject("aio.submit_error", code)) {
      if (code == client::Code::kNoSpace) return -ENOSPC;
      if (code == client::Code::kOutOfMemory) return -ENOMEM;
      if (code == client::Code::kIoTimeout) return -ETIMEDOUT;
      return -EIO;
    }
  }
  return __real_io_submit(context, count, requests);
}
int ChaosServer::Flush(int fd) {
  // A successful test barrier must have gone through the native AIO channel.
  if (IsImage(fd)) {
    errno = EOPNOTSUPP;
    return -1;
  }
  return __real_fsync(fd);
}
#ifdef KYTE_HAS_SPDK
struct DelayedCompletion {
  spdk_bdev_io* io;              // SPDK request awaiting delayed completion.
  spdk_poller* timer = nullptr;  // Poller used to deliver that completion.
  static int Deliver(void* arg) {
    auto* held = static_cast<DelayedCompletion*>(arg);
    spdk_poller_unregister(&held->timer);
    __real_spdk_bdev_io_complete(held->io, SPDK_BDEV_IO_STATUS_SUCCESS);
    delete held;
    return SPDK_POLLER_BUSY;
  }
  static void Complete(spdk_bdev_io* io, spdk_bdev_io_status status) {
    uint64_t delay = 0;
    if (status == SPDK_BDEV_IO_STATUS_SUCCESS && std::string_view(spdk_bdev_get_name(io->bdev)) == "KyteAio") {
      if (io->type == SPDK_BDEV_IO_TYPE_FLUSH) {
        client::Code code;
        if (fault::Inject("aio.flush_complete_error", code)) {
          spdk_bdev_io_complete_aio_status(io, -EIO);
          return;
        }
        delay = fault::Delay("aio.flush_delay");
      } else if (io->type == SPDK_BDEV_IO_TYPE_READ &&
                 ChaosServer::TargetsRead(io->u.bdev.offset_blocks * spdk_bdev_get_block_size(io->bdev))) {
        delay = fault::Delay("aio.target_read_delay");
      }
    }
    if (delay) {
      auto* held = new (std::nothrow) DelayedCompletion{io};
      if (held && (held->timer = SPDK_POLLER_REGISTER(Deliver, held, delay))) return;
      delete held;
      status = SPDK_BDEV_IO_STATUS_FAILED;
    }
    __real_spdk_bdev_io_complete(io, status);
  }
};
#endif
int ChaosServer::Run(int argc, char** argv) try {
  if (argc < 6) throw std::runtime_error("usage: --serve SEED PLAN ARM_FILE PORT [server options]");
  const auto seed = std::stoull(argv[2]);
  std::ifstream input(argv[3]);
  if (!input) throw std::runtime_error("cannot open chaos plan");
  std::vector<fault::Rule> rules;
  bool budget = false;
  fault::Rule rule;
  unsigned code;
  while (input >> rule.site >> rule.probability_ppm >> rule.skip >> rule.max_hits >> code >> rule.delay_us) {
    rule.code = static_cast<client::Code>(code);
    budget = budget || rule.site == "memory.budget";
    rules.push_back(rule);
  }
  if (!input.eof()) throw std::runtime_error("invalid chaos plan row");
  fault::Configure(seed, rules);
  fault::Enable(false);
  if (const char* offset = std::getenv("KYTE_CHAOS_READ_OFFSET")) {
    if (!SystemUtil::ParseUnsigned(offset, read_offset.emplace()))
      throw std::runtime_error("invalid AIO fault read offset");
  }
  const std::string arm = argv[4], armed = arm + ".armed";
  std::atomic<bool> stopping{false};
  std::thread controller([&] {
    bool enabled = false;
    std::optional<uint64_t> original_limit;
    while (!stopping.load()) {
      const bool present = ::access(arm.c_str(), F_OK) == 0;
      if (present != enabled) {
        if (!present && original_limit) {
          memory::SetBudgetLimit(*original_limit);
          original_limit.reset();
        }
        fault::Enable(present);
        enabled = present;
        if (present) {
          LOG(INFO, "chaos_armed seed=%llu plan=%s", (unsigned long long)seed, argv[3]);
          if (budget) {
            client::Code injected;
            if (fault::Inject("memory.budget", injected)) {
              original_limit = memory::GetBudgetSnapshot().limit;
              // A concurrent allocation may outgrow the observed limit before
              // SetBudgetLimit applies it. Acknowledge arming only after success.
              while (!memory::SetBudgetLimit(memory::GetBudgetSnapshot().used + 128)) std::this_thread::yield();
            }
          }
          const int fd = ::open(armed.c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, 0600);
          if (fd >= 0) ::close(fd);
        } else
          ::unlink(armed.c_str());
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (original_limit) memory::SetBudgetLimit(*original_limit);
    fault::Enable(false);
  });
  struct ControllerGuard {
    std::atomic<bool>& stop;  // Flag requesting the controller to stop.
    std::thread& thread;      // Controller thread joined on scope exit.
    ~ControllerGuard() {
      stop.store(true);
      thread.join();
    }
  } guard{stopping, controller};
  std::vector<char*> server_args{argv[0]};
  for (int i = 5; i < argc; ++i) server_args.push_back(argv[i]);
#ifdef KYTE_HAS_SPDK
  using namespace kyte::v2::local;
  const auto open = +[](const ChunkServerConfig& config, DiskMetadataDirectory& identity, MetadataBudget& budget,
                        std::unique_ptr<ChunkFS>& fs) -> Result {
    struct stat st {};
    if (::stat(config.spdk.address.c_str(), &st) != 0 || !S_ISREG(st.st_mode))
      return {client::Code::kInvalidArgument, "AIO image required for fault injection"};
    image_device = st.st_dev;
    image_inode = st.st_ino;
    return ChunkFSFactory::Open(config, identity, budget, fs);
  };
  return ChunkServerHost::Main(server_args.size(), server_args.data(), *open);
#else
  throw std::runtime_error("AIO chaos requires KYTE_ENABLE_SPDK");
#endif
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 2;
}
}  // namespace kytestore::chaos
extern "C" int __wrap_io_submit(io_context_t context, long count, iocb** requests) {
  return kytestore::chaos::ChaosServer::Submit(context, count, requests);
}
extern "C" int __wrap_fsync(int fd) { return kytestore::chaos::ChaosServer::Flush(fd); }
#ifdef KYTE_HAS_SPDK
extern "C" void __wrap_spdk_bdev_io_complete(spdk_bdev_io* io, spdk_bdev_io_status status) {
  kytestore::chaos::DelayedCompletion::Complete(io, status);
}
#endif

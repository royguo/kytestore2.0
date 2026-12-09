#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>
#include <iostream>

#include "chunkserver/file_chunk_fs.h"
#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "service/chunkserver_admin.h"
#include "service/maintenance_scheduler.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::memory_rpc {
using namespace kyte::v2::local;
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << int(r.code) << ": " << r.message << '\n';
    std::abort();
  }
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  {
    // A control stack needs both its reservation and a heap entry for release from another thread.
    const auto original = memory::GetBudgetSnapshot();
    constexpr size_t bytes = RuntimeDefaults::kSchedulerStackBytes;
    bool ran = false;
    assert(memory::SetBudgetLimit(original.used + bytes));
    auto* denied = PhotonMemory::Create([&] { ran = true; }, bytes);
    assert(memory::SetBudgetLimit(0));
    assert(!denied && !ran && memory::GetBudgetSnapshot().stacks == original.stacks);
    auto* retry = PhotonMemory::Create([&] { ran = true; }, bytes);
    assert(retry);
    photon::thread_join(photon::thread_enable_join(retry));
    assert(ran && memory::GetBudgetSnapshot().stacks == original.stacks);
    PhotonFileChunkFS fs(argv[1]);
    Check(fs.Ready());
    LocalChunkStore store(fs);
    Check(store.Create(1));
    const std::string data(1ULL << 20, 'x');
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, data));
    PhotonChunkServerOptions options;
    // The immediate retry below isolates memory recovery after an admitted Read failed.
    options.admission.read.mib_per_second = 0;
    PhotonChunkServer server(store, options);
    // Both the first and the second startup fiber may exhaust the stack budget.
    // Every failed attempt must release its listener and any earlier fiber.
    const uint64_t allowances[] = {0, 128ULL << 10, photon::DEFAULT_STACK_SIZE + (128ULL << 10)};
    for (uint64_t allowance : allowances) {
      const auto base = kytestore::memory::GetBudgetSnapshot();
      assert(kytestore::memory::SetBudgetLimit(base.used + allowance));
      const auto result = server.Start();
      assert(kytestore::memory::SetBudgetLimit(0));
      assert(result.code == Code::kOutOfMemory);
      assert(kytestore::memory::GetBudgetSnapshot().stacks == base.stacks);
    }
    Check(server.Start());
    {
      ChunkServerAdminEndpoint admin(server);
      const auto base = kytestore::memory::GetBudgetSnapshot();
      assert(kytestore::memory::SetBudgetLimit(base.used + (128ULL << 10)));
      const auto result = admin.Start();
      assert(kytestore::memory::SetBudgetLimit(0));
      assert(result.code == Code::kOutOfMemory);
      Check(admin.Start());
      admin.Stop();
    }
    {
      MaintenanceScheduler scheduler;
      const auto run = [](const std::atomic<bool>&) { return Result{}; };
      const auto base = kytestore::memory::GetBudgetSnapshot();
      // Fail before the timer thread, then after the first owner fiber is allocated.
      for (uint64_t extra : {uint64_t(0), RuntimeDefaults::kSchedulerStackBytes +
                                              RuntimeDefaults::MaintenanceFiberStack(photon::DEFAULT_STACK_SIZE)}) {
        assert(kytestore::memory::SetBudgetLimit(base.used + extra + (128ULL << 10)));
        const auto result = scheduler.Start(
            {{MaintenanceTask::ChunkMetaCheckpoint, 1000000, run}, {MaintenanceTask::Recovery, 1000000, run}});
        assert(kytestore::memory::SetBudgetLimit(0));
        assert(result.code == Code::kOutOfMemory && kytestore::memory::GetBudgetSnapshot().stacks == base.stacks);
      }
      Check(scheduler.Start({{MaintenanceTask::Recovery, 1000000, run}}));
      const auto charged = kytestore::memory::GetBudgetSnapshot().stacks - base.stacks;
      assert(charged >= RuntimeDefaults::kSchedulerStackBytes &&
             charged <= RuntimeDefaults::kSchedulerStackBytes +
                            RuntimeDefaults::MaintenanceFiberStack(photon::DEFAULT_STACK_SIZE) + (32ULL << 10));
      scheduler.Stop();
      scheduler.Stop();
      assert(kytestore::memory::GetBudgetSnapshot().stacks == base.stacks);
    }
    PhotonChunkClient client;
    Check(client.Connect("127.0.0.1", server.port()));
    std::string output(data.size(), ' ');
    Check(client.ReadInto(1, 0, data.size(), output.data()));
    assert(output == data);
    const auto before = kytestore::memory::GetBudgetSnapshot();
    PhotonChunkClient extra;
    assert(kytestore::memory::SetBudgetLimit(before.used + (128ULL << 10)));
    Check(extra.Connect("127.0.0.1", server.port()));
    assert(kytestore::memory::GetBudgetSnapshot().stacks == before.stacks);
    assert(server.GetConnectionStats().stack_bytes == 2 * options.connections.stack_bytes);
    // No client destination allocation: the failure comes from the server Read.
    auto result = client.ReadInto(1, 0, data.size(), output.data());
    assert(result.code == Code::kOutOfMemory);
    assert(server.GetAdmissionSnapshot().inflight == 0 && server.GetAdmissionSnapshot().inflight_bytes == 0);
    assert(kytestore::memory::SetBudgetLimit(0));
    Check(extra.ReadInto(1, 0, data.size(), output.data()));
    assert(output == data);
    extra.Close();
    ChunkInfo info;
    Check(client.GetInfo(1, info));
    assert(info.Status() == 0);
    client.Close();
    server.Stop();
  }
  photon::fini();
  assert(kytestore::memory::GetBudgetSnapshot().stacks == 0);
  std::cout << "PASS control stack OOM cleanup, off-budget connection stacks, RPC OOM reply, released admission, "
               "reusable connection, healthy "
               "chunk\n";
  return 0;
}
}  // namespace kytestore::tests::memory_rpc

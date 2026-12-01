#include "kyte/process_resources.h"

#include <unistd.h>

#include <cassert>
#include <climits>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

#include "kyte/system_memory.h"
#include "kytestore/thread_placement.h"

namespace kytestore::tests::process_resources {
using namespace kyte::v2::local;
class ResourceTest {
 public:
  static void CheckMemoryCeilings(const std::filesystem::path& root) {
    using kyte::SystemMemory;
    const auto membership = root / "membership";
    std::filesystem::create_directories(root / "pod/ms");
    std::ofstream(membership) << "0::/pod/ms\n";
    std::ofstream(root / "memory.max") << "max\n";
    std::ofstream(root / "pod/memory.max") << "268435456\n";
    std::ofstream(root / "pod/ms/memory.max") << "536870912\n";
    assert(SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Unified, root, membership) == (256U << 20));
    std::ofstream(root / "memory.max") << "134217728\n";
    std::ofstream(membership) << "0::/unmounted/container/path\n";
    assert(SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Unified, root, membership) == (128U << 20));
    assert(SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Unified, root, root / "missing") == (128U << 20));
    std::ofstream(root / "memory.max") << "0\n";
    assert(SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Unified, root, membership) == 0);
    std::filesystem::create_directories(root / "memory/ms");
    std::ofstream(membership) << "3:cpu,cpuacct:/service\n4:memory:/ms\n";
    const long page = ::sysconf(_SC_PAGESIZE);
    assert(page > 0);
    std::ofstream(root / "memory/memory.limit_in_bytes") << LONG_MAX / page * page;
    assert(!SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Legacy, root, membership));
    std::ofstream(root / "memory/ms/memory.limit_in_bytes") << "335544320\n";
    assert(SystemMemory::CgroupLimitBytes(SystemMemory::Cgroup::Legacy, root, membership) == (320U << 20));
  }
  static void Run(const std::string& directory) {
    CheckMemoryCeilings(std::filesystem::path(directory) / "cgroup");
    cpu_set_t original{};
    assert(::sched_getaffinity(0, sizeof(original), &original) == 0);
    const auto image = directory + "/" + ChunkServerConfig::kAioImageName;
    std::ofstream(image).close();
    std::filesystem::resize_file(image, 32ULL << 20);
    const std::string data = "--disk-data-dir=" + directory, meta = "--disk-meta-dir=" + directory + "/meta";
    const std::string_view arguments[] = {"0", data, meta};
    ChunkServerConfig config;
    assert(ChunkServerConfigLoader::Parse(arguments, config, [](auto) { return std::nullopt; }).ok());
    ProcessResourceReport report;
    assert(ProcessResources::Inspect(config, report).ok());
    assert(CPU_ISSET(report.owner_cpu, &original));
    assert(report.required_fds <= report.fd_limit && report.helper_cpus.size() > 0);
    assert(!std::filesystem::exists(directory + "/meta"));
    // Blob handles share the image FD. Directory entries do not affect its budget.
    const auto before = report.required_fds;
    std::ofstream(directory + "/1.chunk").put('x');
    assert(ProcessResources::Inspect(config, report).ok() && report.required_fds == before);
    std::filesystem::remove(directory + "/1.chunk");
    ++config.handles.max_open_handles;
    assert(ProcessResources::Inspect(config, report).ok() && report.required_fds == before);
    --config.handles.max_open_handles;
    ++config.rpc.max_connections;
    assert(ProcessResources::Inspect(config, report).ok() && report.required_fds == before + 1);
    --config.rpc.max_connections;
    assert(ProcessResources::Describe(report).find("owner_cpu=") != std::string::npos);
    const auto expect = report.helper_cpus;
    {
      ProcessResources scope;
      assert(scope.Apply(config, report).ok());
      assert(scope.Apply(config, report).code == Code::kConflict);
      cpu_set_t owner{};
      assert(::sched_getaffinity(0, sizeof(owner), &owner) == 0);
      assert(CPU_COUNT(&owner) == 1 && CPU_ISSET(report.owner_cpu, &owner));
      { ProcessResources unused; }  // An unused scope must not reset another owner's helper policy.
      std::thread worker([&] {
        assert(kytestore::ThreadPlacement::BindHelper("kyte-test") == 0);
        cpu_set_t actual{};
        assert(::sched_getaffinity(0, sizeof(actual), &actual) == 0);
        assert(CPU_COUNT(&actual) == int(expect.size()));
        for (auto cpu : expect) assert(CPU_ISSET(cpu, &actual));
      });
      worker.join();
      {
        kytestore::ThreadPlacement::RuntimeScope runtime;
        assert(!runtime.error());
        cpu_set_t allowed{};
        assert(::sched_getaffinity(0, sizeof(allowed), &allowed) == 0);
        assert(CPU_ISSET(report.owner_cpu, &allowed));
        for (auto cpu : expect) assert(CPU_ISSET(cpu, &allowed));
        assert(!runtime.Restore() && !runtime.Restore());
      }
      // Explicit mismatched placement fails without publishing a partial report.
      auto mismatch = config;
      mismatch.placement.owner_cpu = report.owner_cpu;
      mismatch.placement.numa_node = report.numa_node == 0 ? 1 : 0;
      const int old_cpu = report.owner_cpu;
      assert(ProcessResources::Inspect(mismatch, report).code == Code::kInvalidArgument);
      assert(report.owner_cpu == old_cpu);
    }
    cpu_set_t restored{};
    assert(::sched_getaffinity(0, sizeof(restored), &restored) == 0);
    assert(CPU_EQUAL(&restored, &original));
    assert(kytestore::ThreadPlacement::BindHelper("ignored") == 0);
    // Kernel policy may be prohibited in a container; exercise explicit binding
    // when available and the precise error path otherwise, always restoring it.
    assert(ProcessResources::Inspect(config, report).ok());
    if (report.numa_node >= 0) {
      config.placement.numa_node = report.numa_node;
      {
        ProcessResources numa;
        auto result = numa.Apply(config, report);
        if (!result.ok()) assert(result.message.find("NUMA") != std::string::npos);
        std::cout << "NUMA apply=" << kytestore::client::CodeName(result.code) << " " << result.message << '\n';
      }
      assert(::sched_getaffinity(0, sizeof(restored), &restored) == 0 && CPU_EQUAL(&restored, &original));
    }
  }
};
int Entry(int argc, char** argv) {
  assert(argc == 2);
  ResourceTest::Run(argv[1]);
  std::cout << "PASS resource preflight, FD accounting, owner/helper isolation and scoped restoration\n";
  return 0;
}
}  // namespace kytestore::tests::process_resources

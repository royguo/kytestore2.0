#include <photon/photon.h>

#include <iostream>

#include "chunkserver/chunk_repair.h"
#include "client/internal_chunk_client.h"
#include "common/fault_injection.h"
#include "service/chunkserver_runner.h"

namespace kytestore::tests::replica_target {
using namespace kyte::v2::local;
int Entry(int argc, char** argv) {
  if (argc < 4) return 2;
#ifdef KYTE_ENABLE_FAULT_INJECTION
  if (std::string_view(argv[1]) != "-")
    kytestore::fault::Configure(61, {{argv[1], 1000000, 0, 1, Code::kIoError, 1000000}});
#else
  if (std::string_view(argv[1]) != "-") return 2;
#endif
  return ChunkServerHost::Main(argc - 2, argv + 2, ChunkFSFactory::Open);
}
}  // namespace kytestore::tests::replica_target
namespace kytestore::tests::replica_control {
using namespace kyte::v2::local;
int Entry(int argc, char** argv) {
  if ((argc != 6 && argc != 8) || photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 2;
  {
    InternalChunkClient client;
    auto result = client.Connect("127.0.0.1", std::stoul(argv[1]), 45000000);
    ChunkRepairResult receipt;
    auto start = kytestore::SystemUtil::MonotonicMicros();
    const auto id = std::stoull(argv[2]), first = std::stoull(argv[4]), second = std::stoull(argv[5]);
    const std::string_view command = argv[3];
    if (command == "seal" || command == "quarantine") {
      uint64_t observed = UINT64_MAX;
      if (command == "seal") {
        if (argc != 8) return 2;
        kytestore_seal_info_t decision{first, std::stoull(argv[6]), second, UINT64_MAX, std::stoull(argv[7])};
        if (result.ok()) result = client.Seal(id, decision);
        observed = decision.observed_eof;
      } else if (result.ok())
        result = client.Quarantine(id, first, second);
      std::cout << "CONTROL " << unsigned(result.code) << ' ' << observed << std::endl;
    } else {
      if (result.ok()) result = client.Repair({id, RepairKind(std::stoul(argv[3])), first, second}, receipt);
      std::cout << "REPAIR " << unsigned(result.code) << ' ' << receipt.verified_bytes << ' ' << receipt.unique_id
                << ' ' << unsigned(receipt.published) << ' ' << kytestore::SystemUtil::MonotonicMicros() - start << ' '
                << result.message << std::endl;
    }
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::replica_control

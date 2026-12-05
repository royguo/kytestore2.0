#include "kytestore/chunk_sdk.h"
#include "ut/common/embedded_chunk.h"

namespace kytestore::tests::sdk {
void Check(const Status&);
void AppendReceipt(ChunkSdk&, bool);
void AppendCapacity(ChunkSdk&, bool);
void FrozenLifecycle(ChunkSdk&, ChunkSdkOptions, bool);
}  // namespace kytestore::tests::sdk

namespace kytestore::tests::chunk_client_contract {
extern "C" int kytestore_test_client_c(int, char**);
int Entry(int argc, char** argv) {
  assert(argc == 2);
  EmbeddedChunk disk(argv[1]);
  auto port = std::to_string(disk.port());
  char* args[] = {argv[0], port.data()};
  assert(kytestore_test_client_c(2, args) == 0);
  disk.EnableRecovery();
  ChunkSdkOptions options;
  options.port = disk.port();
  ChunkSdk client;
  sdk::Check(client.Open(options));
  sdk::AppendReceipt(client, false);
  sdk::AppendCapacity(client, false);
  sdk::FrozenLifecycle(client, options, false);
  // Reconnect the client and prove stale writes are still fenced by the original server-side evidence.
  client.Close();
  sdk::Check(client.Open(options));
  sdk::AppendReceipt(client, true);
  sdk::AppendCapacity(client, true);
  sdk::FrozenLifecycle(client, options, true);
  return 0;
}
}  // namespace kytestore::tests::chunk_client_contract

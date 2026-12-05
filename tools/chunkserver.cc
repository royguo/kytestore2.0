#include "service/chunkserver_runner.h"
#include "version.h"
int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_chunkserver")) return 0;
  return kyte::v2::local::ChunkServerHost::Main(argc, argv, kyte::v2::local::ChunkFSFactory::Open);
}

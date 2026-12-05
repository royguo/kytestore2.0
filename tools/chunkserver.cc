#include "service/chunkserver_runner.h"
int main(int argc, char** argv) {
  return kyte::v2::local::ChunkServerHost::Main(argc, argv, kyte::v2::local::ChunkFSFactory::Open);
}

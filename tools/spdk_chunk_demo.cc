#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <csignal>
#include <iostream>

#include "chunkserver/spdk_chunk.h"
namespace kytestore::tools::spdk_demo {
using namespace kyte::v2::local;
static volatile std::sig_atomic_t stopped = 0;
static void Stop(int) { stopped = 1; }
static bool Check(const Result& r) {
  if (!r.ok()) std::cerr << r.message << '\n';
  return r.ok();
}
int Serve(uint16_t port) {
  PhotonSpdkChunkFS fs;
  if (!Check(fs.Initialize())) return 1;
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  PhotonChunkServer server(store);
  if (!Check(server.Start(port))) return 1;
  std::signal(SIGTERM, Stop);
  std::signal(SIGINT, Stop);
  std::cout << "listening 127.0.0.1:" << server.port()
            << " (SPDK malloc Blobstore; VOLATILE data and metadata; no durable ACK)" << std::endl;
  while (!stopped) photon::thread_usleep(10000);
  server.Stop();
  return Check(fs.Close()) ? 0 : 1;
}
}  // namespace kytestore::tools::spdk_demo
int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "spdk_chunk_demo PORT\n";
    return 2;
  }
  try {
    const auto port = std::stoul(argv[1]);
    if (!port || port > 65535) return 2;
    if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 3;
    const int result = kytestore::tools::spdk_demo::Serve(static_cast<uint16_t>(port));
    photon::fini();
    return result;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
  }
}

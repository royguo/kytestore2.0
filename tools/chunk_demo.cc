#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <random>

#include "transport/photon_chunk.h"
using namespace kyte::v2::local;
class ChunkDemo {
 public:
  static bool Check(const Result& r) {
    if (!r.ok()) std::cerr << r.message << '\n';
    return r.ok();
  }
  static int Verify(uint16_t port) {
    PhotonChunkClient sdk;
    if (!Check(sdk.Connect("127.0.0.1", port))) return 1;
    std::string output = "stale";
    if (!Check(sdk.Read(42, 0, 1, output)) || output != "a" || sdk.Create(42).code != Code::kAlreadyExists) return 1;
    ChunkInfo created;
    if (!Check(sdk.Create(43)) || !Check(sdk.GetInfo(43, created)) ||
        !Check(sdk.Append(43, created.unique_id, 0, "new chunk")) || !Check(sdk.Read(43, 0, 9, output)) ||
        output != "new chunk")
      return 1;
    std::cout << "PASS restart reopens validated chunks without overwriting; new chunks work (no data ACK durability "
                 "assertion)\n";
    return 0;
  }
  static int Smoke(uint16_t port) {
    PhotonChunkClient sdk;
    if (!Check(sdk.Connect("127.0.0.1", port)) || !Check(sdk.Create(42))) return 1;
    ChunkInfo created;
    if (!Check(sdk.GetInfo(42, created))) return 1;
    const std::string first(2048, 'a'), second(2048, 'b');
    std::string output;
    if (!Check(sdk.Append(42, created.unique_id, 0, first)) ||
        !Check(sdk.Append(42, created.unique_id, 2048, second)) || !Check(sdk.Read(42, 0, 4096, output)))
      return 1;
    if (output != first + second) return 1;
    std::string expected = first + second;
    std::string more(65536, '\0');
    for (size_t i = 0; i < more.size(); ++i) more[i] = static_cast<char>(i * 17);
    if (!Check(sdk.Append(42, created.unique_id, expected.size(), more))) return 1;
    expected += more;
    std::mt19937 random(42);
    for (unsigned i = 0; i < 1000; ++i) {
      const size_t offset = random() % expected.size();
      const size_t length = std::min<size_t>(1 + random() % 8192, expected.size() - offset);
      if (!Check(sdk.Read(42, offset, length, output)) || output != expected.substr(offset, length)) return 1;
    }
    if (!Check(sdk.Create(44)) || !Check(sdk.GetInfo(44, created)) ||
        sdk.Append(44, created.unique_id, 1, "stale").code != Code::kOffsetMismatch ||
        sdk.Read(44, 0, 1, output).code != Code::kReadPastEnd ||
        sdk.Read(42, expected.size(), 1, output).code != Code::kReadPastEnd ||
        sdk.Read(999, 0, 1, output).code != Code::kNotFound || sdk.Create(42).code != Code::kAlreadyExists)
      return 1;
    std::cout << "PASS separate-process TCP SDK: 2KiB appends, cross-page data, 1000 random reads, error paths\n";
    return 0;
  }
};
int main(int argc, char** argv) {
  if (argc != 3) {
    std::cerr << "chunk_demo smoke PORT | verify PORT\n";
    return 2;
  }
  int result = 2;
  try {
    const std::string port_text = argv[argc - 1];
    if (port_text.empty() || port_text.find_first_not_of("0123456789") != std::string::npos) return 2;
    const auto value = std::stoul(port_text);
    if (value > 65535 || value == 0) return 2;
    if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) != 0) return 3;
    if (argc == 3 && std::string(argv[1]) == "smoke") result = ChunkDemo::Smoke(value);
    if (argc == 3 && std::string(argv[1]) == "verify") result = ChunkDemo::Verify(value);
    photon::fini();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 2;
  }
  return result;
}

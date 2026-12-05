#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>

#include "common/crc32c.h"
using namespace kyte::v2::local;
int main(int argc, char** argv) {
  if (argc != 4) {
    std::cerr << "usage: crc_bench dispatch|portable|hardware BYTES ITERATIONS\n";
    return 2;
  }
  try {
    const std::string name = argv[1];
    const size_t size = std::stoull(argv[2]), iterations = std::stoull(argv[3]);
    if (!size || size > (64ULL << 20) || !iterations) throw std::runtime_error("invalid size/count");
    auto fn = ExtendCrc32c;
    if (name == "portable")
      fn = crc32c::PortableExtend;
    else if (name == "hardware") {
      if (!crc32c::HardwareAvailable()) {
        std::cerr << "hardware CRC32C unavailable\n";
        return 77;
      }
      fn = crc32c::HardwareExtend;
    } else if (name != "dispatch")
      return 2;
    std::string input(size, 'x');
    if (fn(0, input) != crc32c::PortableExtend(0, input)) throw std::runtime_error("CRC mismatch");
    const auto start = std::chrono::steady_clock::now();
    uint32_t checksum = 0;
    for (size_t i = 0; i < iterations; ++i) {
      input[i % size] = char(i);
      checksum ^= fn(0, input);
    }
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    std::cout << "algorithm,bytes,iterations,seconds,mib_s,checksum\n"
              << name << ',' << size << ',' << iterations << ',' << seconds << ','
              << double(size) * iterations / seconds / (1 << 20) << ',' << checksum << '\n';
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}

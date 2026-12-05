#include "common/crc32c.h"

#include <barrier>
#include <cassert>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>
namespace kytestore::tests::crc32c {
using namespace kyte::v2::local;
static void ConcurrentFirstCall(std::barrier<>* gate) {
  gate->arrive_and_wait();
  for (unsigned i = 0; i < 1000; ++i) {
    assert(Crc32c("123456789") == 0xe3069283U);
    assert(kyte::v2::local::crc32c::HardwareExtend(0, "123456789") == 0xe3069283U);
    assert(kyte::v2::local::crc32c::PortableExtend(0, "123456789") == 0xe3069283U);
  }
}
static void TestConcurrentInitialization() {
  std::barrier gate(8);
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i) threads.emplace_back(&ConcurrentFirstCall, &gate);
  for (auto& thread : threads) thread.join();
}
static std::uint32_t Reference(std::uint32_t initial, std::string_view bytes) {
  std::uint32_t crc = ~initial;
  for (unsigned char byte : bytes) {
    crc ^= byte;
    for (unsigned bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0x82f63b78U & (0U - (crc & 1U)));
  }
  return ~crc;
}
static void Check(std::uint32_t initial, std::string_view bytes) {
  const auto expected = Reference(initial, bytes);
  assert(kyte::v2::local::crc32c::PortableExtend(initial, bytes) == expected);
  assert(kyte::v2::local::crc32c::HardwareExtend(initial, bytes) == expected);
  assert(ExtendCrc32c(initial, bytes) == expected);
  const auto split = bytes.size() / 3;
  assert(ExtendCrc32c(ExtendCrc32c(initial, bytes.substr(0, split)), bytes.substr(split)) == expected);
}

int Entry(int, char**) {
  TestConcurrentInitialization();  // Must precede every dispatcher/CPU-feature call.
#ifdef KYTE_CRC32C_FORCE_PORTABLE
  assert(!kyte::v2::local::crc32c::HardwareAvailable());
#endif
  assert(Crc32c({}) == 0);
  assert(Crc32c("123456789") == 0xe3069283U);
  assert(Crc32c(std::string(32, '\0')) == 0x8a9136aaU);
  assert(Crc32c(std::string(32, '\xff')) == 0x62a8ab43U);
  Check(0xdeadbeefU, {});
  std::mt19937_64 random(42);
  std::string data(65536 + 32, '\0');
  for (char& byte : data) byte = static_cast<char>(random());
  for (std::size_t alignment = 0; alignment < 16; ++alignment) {
    for (std::size_t size = 0; size <= 512; ++size)
      Check(static_cast<std::uint32_t>(random()), {data.data() + alignment, size});
    for (std::size_t size :
         {767, 768, 769, 1023, 1024, 1025, 3071, 3072, 3073, 4089, 4090, 4091, 4092, 4095, 4096, 4097, 65535, 65536})
      Check(static_cast<std::uint32_t>(random()), {data.data() + alignment, size});
  }
  for (int trial = 0; trial < 1000; ++trial) {
    const auto size = random() % 65537;
    const auto alignment = random() % 16;
    Check(static_cast<std::uint32_t>(random()), {data.data() + alignment, size});
  }
  data.resize((64U << 20) + 1);
  for (auto& byte : data) byte = static_cast<char>(random());
  for (size_t size : {size_t(1U << 20), size_t((16U << 20) + 1), size_t(64U << 20)}) {
    const std::string_view input(data.data() + 1, size);
    const uint32_t seed = 0x1234abcd;
    const auto expected = kyte::v2::local::crc32c::PortableExtend(seed, input);
    assert(ExtendCrc32c(seed, input) == expected && kyte::v2::local::crc32c::HardwareExtend(seed, input) == expected);
    uint32_t crc = seed;
    for (size_t i = 0; i < size; i += 65537)
      crc = ExtendCrc32c(crc, input.substr(i, std::min(size - i, size_t(65537))));
    assert(crc == expected);
  }
  std::cout << "PASS CRC32C vectors, portable/hardware dispatch, alignment, streaming, concurrent first-use; hardware="
            << kyte::v2::local::crc32c::HardwareAvailable() << '\n';
  return 0;
}
}  // namespace kytestore::tests::crc32c

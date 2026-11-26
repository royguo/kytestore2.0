#include "stripe_encoder.h"
#include "kyte/crc32c.h"
#include <charconv>
#include <chrono>
#include <cstdio>

int main(int argc, char** argv) {
  constexpr size_t stripe = 512U << 10;
  size_t append_size = 0, rounds = 0;
  auto positive = [](std::string_view arg, size_t& result) {
    const char* end = arg.data() + arg.size();
    const auto parsed = std::from_chars(arg.data(), end, result);
    return parsed.ec == std::errc{} && parsed.ptr == end && result != 0;
  };
  if (argc != 3 || !positive(argv[1], append_size) || stripe % append_size || !positive(argv[2], rounds)) {
    std::fprintf(stderr, "Usage: uaw_encode_bench APPEND_BYTES STRIPES (APPEND_BYTES must divide 524288)\n");
    return 2;
  }
  kyte::meta::ChunkPlan plan;
  plan.ec = {8, 3, stripe};
  plan.packet_bytes = stripe / plan.ec.data_units;
  plan.key = {.chunk_id = 7, .placement_revision = 2};
  plan.writer_epoch = 4;
  plan.replicas.resize(14);
  std::string input(stripe, 0), tail;
  tail.reserve(stripe);
  for (size_t i = 0; i < input.size(); ++i) input[i] = static_cast<char>((i * 113 + (i >> 7)) & 255);
  kytestore::blob::StripeEncoder encoder;
  uint32_t checksum = 0;
  auto encode_stripe = [&](bool verify) {
    kyte::meta::UawProgress proof;
    proof.units.resize(plan.replicas.size());
    uint64_t window = 0;
    tail.clear();
    for (size_t i = 0; i < stripe; i += append_size) {
      const auto bytes = std::string_view(input).substr(i, append_size);
      auto step = encoder.Encode(plan, &proof, tail, bytes, window);
      if (verify) {
        for (const auto& unit : step.protection)
          checksum = kyte::v2::local::ExtendCrc32c(checksum, unit);
      }
      encoder.Acknowledge(step);
      ++proof.version;
      window = step.window_start;
      if (!step.full) {
        for (size_t j = 0; j < step.protection.size(); ++j)
          proof.units[plan.ec.data_units + plan.ec.parity_units + j].valid_end += step.protection[j].size();
        tail.append(bytes);
      }
    }
  };
  encode_stripe(true);
  const auto start = std::chrono::steady_clock::now();
  for (size_t i = 0; i < rounds; ++i) encode_stripe(false);
  const auto elapsed = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
  std::printf("append_bytes,stripes,us_per_stripe,checksum\n%zu,%zu,%.3f,%u\n", append_size, rounds,
              elapsed / rounds, checksum);
}

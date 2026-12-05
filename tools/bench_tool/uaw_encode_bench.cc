#include <charconv>
#include <chrono>
#include <cstdio>

#include "common/crc32c.h"
#include "metaserver/blob_validation.h"
#include "sdk/core/stripe_encoder.h"

int main(int argc, char** argv) {
  constexpr size_t stripe = 512U << 10;
  size_t append_size = 0, rounds = 0, data = 8, parity = 3, inputs = 1;
  auto positive = [](std::string_view arg, size_t& result) {
    const char* end = arg.data() + arg.size();
    const auto parsed = std::from_chars(arg.data(), end, result);
    return parsed.ec == std::errc{} && parsed.ptr == end && result != 0;
  };
  if ((argc != 3 && argc != 5 && argc != 6) || !positive(argv[1], append_size) || stripe % append_size ||
      !positive(argv[2], rounds) || (argc >= 5 && (!positive(argv[3], data) || !positive(argv[4], parity))) ||
      (argc == 6 && (!positive(argv[5], inputs) || inputs > 1024)) || data > kyte::meta::ReadMapInfo::kMaxSlots ||
      parity > kyte::meta::ReadMapInfo::kMaxSlots) {
    std::fprintf(stderr, "Usage: uaw_encode_bench APPEND_BYTES STRIPES [DATA PARITY [INPUT_STRIPES]]\n");
    return 2;
  }
  kyte::meta::ChunkPlan plan;
  plan.ec = {static_cast<uint16_t>(data), static_cast<uint16_t>(parity), stripe};
  if (!kyte::meta::BlobValidation::ValidEc(plan.ec)) return 2;
  plan.packet_bytes = stripe / plan.ec.data_units;
  plan.key = {.chunk_id = 7, .placement_revision = 2};
  plan.writer_epoch = 4;
  plan.replicas.resize(data + 2 * parity);
  std::string input(stripe * inputs, 0), tail;
  tail.reserve(stripe);
  for (size_t i = 0; i < input.size(); ++i) input[i] = static_cast<char>((i * 113 + (i >> 7)) & 255);
  kytestore::blob::StripeEncoder encoder;
  uint32_t checksum = 0;
  auto encode_stripe = [&](size_t index, bool verify) {
    kyte::meta::UawProgress proof;
    proof.units.resize(plan.replicas.size());
    uint64_t window = 0;
    tail.clear();
    for (size_t i = 0; i < stripe; i += append_size) {
      const auto bytes = std::string_view(input).substr((index % inputs) * stripe + i, append_size);
      auto step = encoder.Encode(plan, &proof, tail, bytes, window);
      if (verify) {
        for (size_t row = 0; row < parity; ++row)
          checksum = kyte::v2::local::ExtendCrc32c(checksum, step.payloads[data + (step.full ? 0 : parity) + row]);
      }
      encoder.Acknowledge(step);
      ++proof.version;
      window = step.window_start;
      if (!step.full) {
        for (size_t j = data + parity; j < step.payloads.size(); ++j)
          proof.units[j].valid_end += step.payloads[j].size();
        tail.append(bytes);
      }
    }
  };
  encode_stripe(0, true);
  const auto start = std::chrono::steady_clock::now();
  for (size_t i = 0; i < rounds; ++i) encode_stripe(i, false);
  const auto elapsed = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count();
  std::printf("append_bytes,stripes,us_per_stripe,checksum\n%zu,%zu,%.3f,%u\n", append_size, rounds, elapsed / rounds,
              checksum);
}

#include <array>
#include <chrono>
#include <cstdio>
#include <string>

#include "kytestore/sdk.h"

// Serial public SDK appends to a live 8+3 UAW group. Reopen and verify every byte.
int main(int argc, char** argv) {
  if (argc != 3) {
    std::fprintf(stderr, "Usage: blob_append_bench RS_HOST:PORT NEW_BLOB_NAME\n");
    return 2;
  }
  constexpr size_t stripe = 512U << 10, block = 4096, stripes = 4, calls = stripes * stripe / block;
  std::string input(stripes * stripe, 0);
  uint32_t state = 1;
  for (char& c : input) {
    state = state * 1664525 + 1013904223;
    c = static_cast<char>(state >> 24);
  }
  auto ok = [](const kytestore::Status& status) {
    if (!status.ok())
      std::fprintf(stderr, "%s (%s): %s\n", kytestore_status_label(status.code),
                   kytestore_status_label(status.cause_code), status.message.c_str());
    return status.ok();
  };
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobHandle writer;
  if (!ok(sdk.Initialize({argv[1]})) ||
      !ok(sdk.CreateBlob({input.size(), kytestore::ReplicaType::EcUaw, argv[2], {8, 3, stripe}}, id)) ||
      !ok(sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer)))
    return 1;
  using Clock = std::chrono::steady_clock;
  std::array<double, calls> latencies{};
  for (size_t i = 0; i < calls; ++i) {
    const auto bytes = std::string_view(input).substr(i * block, block);
    kytestore::BlobAppendResult result{};
    const auto start = Clock::now();
    auto status = writer.Append(bytes, result);
    latencies[i] = std::chrono::duration<double, std::micro>(Clock::now() - start).count();
    if (!ok(status) || result.offset != i * block || result.length != block) return 1;
  }
  kytestore::BlobHandle reader;
  std::string data(input.size(), 0);
  size_t read = 0;
  if (!ok(writer.Close()) || !ok(sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader)) ||
      !ok(reader.PRead(0, data.data(), data.size(), read)) || read != input.size() || data != input ||
      !ok(reader.Close()))
    return 1;
  std::puts("offset,append_us");
  // The first stripe warms the connections, encoder, disk allocation and runtime.
  for (size_t i = stripe / block; i < calls; ++i) std::printf("%zu,%.3f\n", i * block, latencies[i]);
  return 0;
}

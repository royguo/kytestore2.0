#include <chrono>
#include <iostream>
#include <thread>

#include "../chaos/blob_chaos.h"

// A controller kills or restarts the selected processes at READY. All observations use the public Blob SDK.
int main(int argc, char** argv) {
  using namespace kytestore;
  using namespace kytestore::chaos;
  using Clock = std::chrono::steady_clock;
  constexpr size_t block = 4096, stripe = 512U << 10, tail = stripe - block;
  try {
    if (argc != 4) {
      std::cerr << "usage: uaw_window_probe RS NAME close|orphan|read|takeover\n";
      return 2;
    }
    const std::string_view mode = argv[3];
    const auto bytes = Payload(781, stripe);
    const auto data = std::string_view(bytes);
    const auto micros = [](auto start) {
      return std::chrono::duration<double, std::micro>(Clock::now() - start).count();
    };
    SdkOptions options{argv[1]};
    options.read_timeout_ms = options.write_timeout_ms = 3000;
    Sdk sdk;
    Check(sdk.Initialize(options), "initialize");
    BlobHandle handle;
    BlobId id{};
    if (mode == "close" || mode == "orphan") {
      Check(sdk.CreateBlob({2 * stripe, ReplicaType::EcUaw, argv[2], {8, 3, stripe}}, id), "create");
      Check(sdk.OpenBlob(id, BlobOpenMode::Append, handle), "open writer");
      for (size_t at = 0; at < tail; at += block) {
        BlobAppendResult result;
        Check(handle.Append(data.substr(at, block), result), "append tail");
        Require(result.offset == at && result.length == block, "incorrect append receipt");
      }
      if (mode == "close") {
        Check(handle.Close(), "publish tail");
      } else {
        std::cout << "READY" << std::endl;
        std::string reply;
        std::getline(std::cin, reply);
        throw std::runtime_error("controller must kill the acknowledged writer");
      }
    } else if (mode == "read") {
      Check(sdk.LookupBlobId(argv[2], id), "lookup");
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, handle), "open reader");
      ReadExactly(handle, 0, data.substr(0, block), false);
      std::cout << "READY" << std::endl;
      std::string reply;
      Require(std::getline(std::cin, reply) && reply == "continue", "controller lost");
      // Every range targets the same missing data unit and needs the published partial-stripe proof.
      std::string out(block, 0);
      for (size_t i = 0; i < 104; ++i) {
        const auto offset = i % 16 * block;
        size_t got = 0;
        const auto start = Clock::now();
        Check(handle.PRead(offset, out.data(), block, got), "degraded PRead");
        const auto us = micros(start);
        Require(got == block && out == data.substr(offset, block), "incorrect recovered bytes");
        std::cout << "read," << i << ',' << us << '\n';
      }
    } else if (mode == "takeover") {
      Check(sdk.LookupBlobId(argv[2], id), "lookup");
      const auto start = Clock::now();
      for (;;) {
        const auto status = sdk.OpenBlob(id, BlobOpenMode::Append, handle);
        if (status.ok()) break;
        if (status.code != KYTESTORE_BUSY || Clock::now() - start >= std::chrono::seconds(30))
          Check(status, "acquire successor");
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      const auto us = micros(start);
      BlobAppendResult result;
      Check(handle.Append(data.substr(tail), result), "continue recovered writer");
      Require(result.offset == tail && result.length == block, "incorrect takeover offset");
      Check(handle.Close(), "close successor");
      BlobHandle reader;
      Check(sdk.OpenBlob(id, BlobOpenMode::ReadOnly, reader), "reopen recovered Blob");
      ReadExactly(reader, 0, data, false);
      Check(reader.Close(), "close recovered reader");
      std::cout << "takeover,0," << us << '\n';
    } else {
      return 2;
    }
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}

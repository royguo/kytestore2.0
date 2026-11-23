#include <kytestore/chunk_sdk.h>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace kytestore::benchmarks {
using Clock = std::chrono::steady_clock;


void Check(const Status& status) {
    if (!status.ok()) throw std::runtime_error(status.message);
}

void RunPhase(ChunkSdk& sdk, uint64_t first_id, const std::vector<uint64_t>& uids,
              size_t count, size_t bytes, bool read) {
    std::vector<std::vector<double>> samples(uids.size(), std::vector<double>(count));
    std::vector<std::exception_ptr> errors(uids.size());
    Clock::time_point start;
    std::barrier gate(static_cast<std::ptrdiff_t>(uids.size()), [&]() noexcept {
        start = Clock::now();
    });
    std::vector<std::thread> threads;
    for (size_t t = 0; t < uids.size(); ++t) {
        threads.emplace_back([&, t] {
            gate.arrive_and_wait();
            try {
                const uint64_t id = first_id + t;
                for (uint64_t i = 0; i < count; ++i) {
                    std::string data(bytes, static_cast<char>(1 + (id * 37 + i) % 251));
                    std::memcpy(data.data(), &id, sizeof(id));
                    std::memcpy(data.data() + sizeof(id), &i, sizeof(i));
                    const auto offset = i * bytes;
                    const auto began = Clock::now();
                    if (read) {
                        std::string result;
                        Check(sdk.ReadChunk(id, offset, bytes, result));
                        samples[t][i] = std::chrono::duration<double, std::micro>(Clock::now()-began).count();
                        if (result != data) throw std::runtime_error("read payload mismatch");
                    } else {
                        const auto result = sdk.AppendChunk(id, uids[t], offset, data);
                        samples[t][i] = std::chrono::duration<double, std::micro>(Clock::now()-began).count();
                        Check(result);
                        if (!result.info.server_replied || result.info.assigned_offset != offset ||
                            result.info.observed_eof != offset + bytes || result.info.unique_id != uids[t])
                            throw std::runtime_error("Append receipt mismatch");
                    }
                }
            } catch (...) {
                errors[t] = std::current_exception();
            }
        });
    }
    for (auto& thread : threads) thread.join();
    const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
    std::vector<double> latency;
    for (size_t t = 0; t < uids.size(); ++t) {
        if (errors[t]) std::rethrow_exception(errors[t]);
        latency.insert(latency.end(), samples[t].begin(), samples[t].end());
    }
    std::sort(latency.begin(), latency.end());
    const auto n = latency.size();
    std::cout << (read ? "read" : "append") << ',' << n << ',' << seconds << ','
              << n * bytes / (seconds * 1048576) << ',' << latency[n/2] << ','
              << latency[n*99/100] << '\n';
}
}

int main(int argc, char** argv) try {
    using namespace kytestore;
    using namespace kytestore::benchmarks;
    if (argc != 7) return 2;
    const auto callers = std::stoul(argv[2]);
    const auto count = std::stoul(argv[3]);
    const auto bytes = std::stoul(argv[4]);
    const uint64_t first_id = std::stoull(argv[5]);
    const std::string_view operation = argv[6];
    if (operation!="run" && operation!="verify") return 2;
    if (!callers || callers > ChunkSdkOptions::kMaxConnections || !count || count > 65536 || bytes < 16 || bytes > KYTESTORE_IO_HARD_LIMIT ||
        count * bytes > (128ULL<<20)) return 2;
    ChunkSdkOptions options;
    options.port = static_cast<uint16_t>(std::stoul(argv[1]));
    options.max_connections = callers;
    options.max_append_batch = 1;
    options.timeout_us = 10000000;
    ChunkSdk sdk;
    Check(sdk.Open(options));
    std::vector<uint64_t> uids(callers);
    for (size_t t = 0; t < callers; ++t) {
        if(operation=="run") Check(sdk.CreateChunk(first_id + t, {count * bytes, true}));
        ChunkInfo info;
        Check(sdk.GetChunkInfo(first_id + t, info));
        if (!info.unique_id || info.observed_size != (operation=="run"?0:count*bytes)) throw std::runtime_error("unexpected Chunk identity or size");
        uids[t] = info.unique_id;
    }
    std::cout << "op,operations,seconds,mib_s,p50_us,p99_us\n";
    if(operation=="run") RunPhase(sdk, first_id, uids, count, bytes, false);
    RunPhase(sdk, first_id, uids, count, bytes, true);
    // Leave one Writable object for restart scanning. All other Chunks get a durable Seal.
    if(operation=="run") {
        for(size_t t=0;t+1<callers;++t)
            Check(sdk.SealChunk(first_id+t,{count*bytes,1,1,uids[t]}));
    } else {
        for(size_t t=0;t<callers;++t) {
            ChunkInfo info;
            Check(sdk.GetChunkInfo(first_id+t,info));
            if(info.state!=(t+1<callers?KYTESTORE_CHUNK_SEALED_STATE:KYTESTORE_CHUNK_WRITABLE))
                throw std::runtime_error("unexpected state after restart");
        }
    }
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
}

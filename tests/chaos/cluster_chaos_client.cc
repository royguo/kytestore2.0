#include "blob_chaos.h"
#include "kytestore/client/chunk_profile.h"
#include <iostream>
#include <thread>

namespace kytestore::chaos {
class ClusterClient {
 public:
  ClusterClient(std::string_view address, std::string_view layout, std::string_view name, uint64_t seed)
      : name_(name), seed_(seed) {
    constexpr size_t stripe = 8192;
    options_ = {2U << 20, ReplicaType::Replica, name_, {}, 4};
    if (layout == "aw") options_ = {2U << 20, ReplicaType::EcAw, name_, {2, 2, stripe}};
    else if (layout == "uaw") options_ = {2U << 20, ReplicaType::EcUaw, name_, {2, 2, stripe}};
    else Require(layout == "replica", "unknown Blob layout");
    const bool aligned = options_.replica_type == ReplicaType::EcAw;
    base_ = Payload(seed, 2 * stripe + (aligned ? 0 : 1 + seed % 3000));
    step_ = Payload(seed ^ 0xc513e7, aligned ? stripe : 37 + seed % 1543);
    marker_ = Payload(seed ^ 0x7aa1, aligned ? stripe : 201);
    Check(sdk_.Initialize({address, 2200, 180, 250}), "initialize");
  }

  void Run(std::string_view action, std::string_view identity, size_t adopted) {
    if (action == "capacity-boundary") {
      DefaultCapacityBoundary();
      return;
    }
    if (action == "control-outage") {
      auto s = sdk_.LookupBlobId(name_, id_);
      Require((s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_DEADLINE_EXCEEDED ||
               s.code == KYTESTORE_IO_TIMEOUT) && !id_.high && !id_.low, "fresh lookup during control outage");
      return;
    }
    if (action == "create") {
      Check(sdk_.CreateBlob(options_, id_), "create");
      BlobId duplicate{}, resolved{};
      Require(sdk_.CreateBlob(options_, duplicate).code == KYTESTORE_ALREADY_EXISTS, "duplicate live Blob name");
      Check(sdk_.LookupBlobId(name_, resolved), "resolve original name after conflict");
      Require(resolved.high == id_.high && resolved.low == id_.low, "conflict changed the name binding");
      auto writer = Writer(true);
      BlobAppendResult rejected{};
      Require(writer.Append(std::string(options_.capacity_bytes + 1, 'x'), rejected).code == KYTESTORE_OUT_OF_RANGE &&
              !rejected.length, "Append crossing capacity");
      if (options_.replica_type == ReplicaType::EcAw)
        Require(writer.Append("x", rejected).code == KYTESTORE_INVALID_ARGUMENT && !rejected.length,
                "unaligned AW Append");
      const size_t split = options_.replica_type == ReplicaType::EcAw ? 8192 : 1 + seed_ % 4095;
      auto bytes = std::string_view(base_);
      Require(Write(writer, bytes.substr(0, split), false) == 0, "initial offset");
      Require(Write(writer, bytes.substr(split), true) == split, "second offset");
      Check(writer.Close(), "close confirmed prefix");
      Verify(base_);
      std::string formatted;
      Check(FormatBlobId(id_, formatted), "format ID");
      std::cout << "ID " << formatted << ' ' << base_.size() << std::endl;
      return;
    }

    Check(sdk_.LookupBlobId(name_, id_), "lookup");
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format ID");
    Require(formatted == identity, "name resolved to a different Blob");
    if (action == "control-alive") return;
    if (action == "readable" || action == "unreadable" || action == "routed-read") {
      BlobHandle h;
      Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, h), "open cached reader");
      const auto warm_at = seed_ % 8192;
      if (action == "routed-read") ReadExactly(h, warm_at, std::string_view(base_).substr(warm_at, 1), false);
      Signal("READY");
      if (action == "routed-read") {
        ReadExactly(h, warm_at, std::string_view(base_).substr(warm_at, 1), true);
        const std::string route = options_.replica_type == ReplicaType::Replica ? "alternate" : "ec_full";
        std::string metrics;
        Check(sdk_.GetMetricsText(metrics), "read route metrics");
        const auto key = "kytestore_sdk_blob_read_extents_total{route=\"" + route + "\"} ";
        const auto pos = metrics.find(key);
        Require(pos != metrics.npos && std::stoull(metrics.substr(pos + key.size())) > 0,
                "expected a degraded read on the selected disk");
        ReadExactly(h, 0, base_, true);
        std::cout << "ROUTE " << route << std::endl;
      } else if (action == "readable") ReadExactly(h, 0, base_, true);
      else {
        Completion done;
        std::string bytes(base_.size(), '?');
        size_t got = 123;
        Check(h.PReadAsync(0, bytes.data(), bytes.size(), got, done), "queue read with no online disks");
        const auto s = done.Wait();
        Require((s.code == KYTESTORE_UNAVAILABLE || s.code == KYTESTORE_IO_TIMEOUT ||
                 s.code == KYTESTORE_DEADLINE_EXCEEDED) && got == 0,
                "read across unavailable disks did not fail cleanly");
        std::cout << "READ_ERROR " << kytestore_status_label(s.code) << std::endl;
      }
      Check(h.Close(), "close cached reader");
    } else if (action == "crash-writer" || action == "racing-writer" || action == "stalled-writer" ||
               action == "returning-writer") {
      auto writer = Writer();
      BlobAppendResult out{};
      Completion done;
      Signal("READY");
      Check(writer.AppendAsync(step_, out, done), "submit suffix");
      std::cout << "SUBMITTED" << std::endl;
      auto final = done.Wait();
      if (action == "stalled-writer") {
        Require(final.code == KYTESTORE_OUTCOME_UNKNOWN && final.cause_code != KYTESTORE_OK && out.length == 0,
                "missing disk receipts failed to report an uncertain Append");
        Require(writer.Append(step_, out).code == KYTESTORE_OUTCOME_UNKNOWN && out.length == 0,
                "uncertain writer accepted a second Append");
        std::cerr << "unconfirmed Append cause=" << kytestore_status_label(final.cause_code) << std::endl;
        Signal("UNKNOWN");
        throw std::runtime_error("uncertain writer was expected to be stopped");
      }
      Check(final, "complete suffix");
      Require(out.offset == base_.size() && out.length == step_.size(), "acknowledged wrong range");
      if (action == "returning-writer") {
        // A separate reader can only inspect bytes published by the writer's periodic Checkin.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        for (;;) {
          BlobStat stat;
          Check(sdk_.StatBlob(id_, stat), "observe active Checkin");
          if (stat.used_size_bytes == out.offset + out.length) break;
          Require(stat.used_size_bytes == base_.size() && std::chrono::steady_clock::now() < deadline,
                  "unexpected or missing published active EOF");
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
      }
      Signal("ACK");
      if (action == "returning-writer") {
        Require(Write(writer, marker_, false) == base_.size() + step_.size(), "old writer lost its append position");
        Check(writer.Close(), "close original writer after disk return");
        Verify(base_ + step_ + marker_);
        std::cout << "ADOPTED " << step_.size() << std::endl;
        return;
      }
      throw std::runtime_error("writer was expected to be stopped by the harness");
    } else if (action == "verify-active") {
      Verify(base_ + step_);
    } else if (action == "takeover" || action == "uncertain-takeover" || action == "extend") {
      auto writer = Writer();
      if (action == "extend") Require(Write(writer, step_, true) == base_.size(), "resumed append offset");
      const size_t at = Write(writer, marker_, false);
      Require(at >= base_.size() && at <= base_.size() + step_.size(), "recovered EOF outside the offered range");
      if (action != "uncertain-takeover") Require(at == base_.size() + step_.size(), "acknowledged suffix was lost");
      Check(writer.Close(), "close successor");
      Verify(base_ + step_.substr(0, at - base_.size()) + marker_);
      std::cout << "ADOPTED " << at - base_.size() << std::endl;
    } else if (action == "verify") {
      Require(adopted <= step_.size(), "invalid recorded suffix");
      Verify(base_ + step_.substr(0, adopted) + marker_);
    } else throw std::runtime_error("unknown workload operation");
  }

 private:
  void DefaultCapacityBoundary() {
    const size_t capacity = client::ChunkCreateProfile::kDefaultCapacityBytes;
    constexpr size_t overlap = 13, suffix = 8192, batch = 1U << 20;
    options_.capacity_bytes = capacity - overlap + suffix;
    Check(sdk_.CreateBlob(options_, id_), "create default-capacity test Blob");
    auto writer = Writer(true);
    auto blocks = [&](auto consume) {
      for (size_t at = 0; at < capacity - overlap; at += batch)
        consume(at, Payload(seed_ ^ at, std::min(batch, capacity - overlap - at)));
      consume(capacity - overlap, Payload(seed_ ^ capacity, suffix));
    };
    blocks([&](size_t at, const auto& bytes) {
      Require(Write(writer, bytes, false) == at, "wrong offset across default group rotation");
    });
    Check(writer.Close(), "close full default group and successor");
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open full-size Blob");
    blocks([&](size_t at, const auto& bytes) { ReadExactly(reader, at, bytes, true); });
    Check(reader.Close(), "close verified full-size Blob");
    std::string formatted;
    Check(FormatBlobId(id_, formatted), "format ID");
    std::cout << "BOUNDARY " << formatted << ' ' << capacity << std::endl;
  }

  static void Signal(const char* message) {
    std::cout << message << std::endl;
    std::string reply;
    Require(std::getline(std::cin, reply) && reply == "continue", "lost chaos controller");
  }
  BlobHandle Writer(bool initial_placement = false) {
    BlobHandle h;
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(35);
    for (;;) {
      auto status = sdk_.OpenBlob(id_, BlobOpenMode::Append, h);
      if (status.ok()) return h;
      // An MS can still hold its pre-registration placement view on the first
      // open. Subsequent takeover probes must observe failures directly.
      const bool waiting = status.code == KYTESTORE_BUSY ||
          (initial_placement && status.code == KYTESTORE_UNAVAILABLE && status.cause_code == KYTESTORE_OK);
      if (!waiting || std::chrono::steady_clock::now() >= until) Check(status, "acquire writer");
      std::this_thread::sleep_for(std::chrono::milliseconds(120));
    }
  }
  static size_t Write(BlobHandle& h, std::string_view data, bool async) {
    BlobAppendResult out{};
    if (async) {
      Completion done;
      Check(h.AppendAsync(data, out, done), "queue Append");
      Check(done.Wait(), "complete Append");
    } else Check(h.Append(data, out), "Append");
    Require(out.length == data.size(), "incomplete Append reported success");
    return out.offset;
  }
  void Verify(std::string_view expected) {
    BlobStat stat;
    Check(sdk_.StatBlob(id_, stat), "stat");
    Require(stat.used_size_bytes == expected.size() && stat.capacity_bytes == options_.capacity_bytes &&
            stat.replica_type == options_.replica_type, "persisted Blob size or layout differs");
    BlobHandle reader;
    Check(sdk_.OpenBlob(id_, BlobOpenMode::ReadOnly, reader), "open reader");
    ReadExactly(reader, 0, expected, false);
    const auto at = seed_ % expected.size();
    ReadExactly(reader, at, expected.substr(at), true);
    char suffix[2]{};
    size_t got = 0;
    Check(reader.PRead(expected.size() - 1, suffix, sizeof(suffix), got), "read across EOF");
    Require(got == 1 && suffix[0] == expected.back(), "short read did not stop at published EOF");
    char byte{};
    got = 1;
    Check(reader.PRead(expected.size(), &byte, 1, got), "read at EOF");
    Require(got == 0, "exact EOF produced data");
    auto s = reader.PRead(expected.size() + 1, &byte, 1, got);
    Require(s.code == KYTESTORE_OUT_OF_RANGE && !got, "new handle exposed bytes beyond acknowledged EOF");
    Check(reader.Close(), "close verified reader");
  }

  Sdk sdk_;
  std::string name_;
  uint64_t seed_;
  BlobCreateOptions options_;
  BlobId id_{};
  std::string base_, step_, marker_;
};
}  // namespace kytestore::chaos

int main(int argc, char** argv) {
  if (argc != 8) return 2;
  try {
    kytestore::chaos::ClusterClient client(argv[1], argv[3], argv[4], std::stoull(argv[5]));
    client.Run(argv[2], argv[6], std::stoull(argv[7]));
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}

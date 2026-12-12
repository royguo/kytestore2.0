#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <sstream>
#include <vector>

#include "file_faults.h"
#include "kytestore/cache/cache.h"
using namespace kytestore;
using namespace kytestore::cache;

static void EntryContract() {
  Sdk blob;
  Cache cache;
  Options options;
  EvictionStats stats;
  stats.rounds = 73;
  assert(cache.GetEvictionStats(stats).code == KYTESTORE_CLOSED && stats.rounds == 73);
  ShardSnapshot state;
  uint64_t revision = 7;
  assert(cache.LocalShard(state).code == KYTESTORE_CLOSED);
  assert(cache.ReassignBuckets(0, "move", {{0, 0, 1}}, revision).code == KYTESTORE_CLOSED && revision == 7);
  assert(Cache::BucketForKey("", 0) == UINT32_MAX && Cache::BucketForKey("hello", 128) == 11);
  assert(Cache::BucketForKey(std::string_view("a\0b", 3), 128) != Cache::BucketForKey("a", 128));
  assert(options.recovery_policy == RecoveryPolicy::kBestEffort);
  std::string bytes = "keep";
  bool found = true;
  TopologySnapshot snapshot;
  assert(cache.Topology(snapshot).code == KYTESTORE_CLOSED && !cache.DescriptorId().low);
  uint64_t route = 71;
  assert(cache.BucketOwner(0, route).code == KYTESTORE_CLOSED && route == 71);
  assert(cache.Get("k", bytes).code == KYTESTORE_CLOSED && bytes == "keep");
  assert(cache.Exist("k", found).code == KYTESTORE_CLOSED && found);
  assert(cache.Delete("k").code == KYTESTORE_CLOSED && cache.Touch("k", 50).code == KYTESTORE_CLOSED);
  assert(cache.Put("k", "v", 100).code == KYTESTORE_CLOSED && cache.Flush().code == KYTESTORE_CLOSED);
  options.peer.advertise_ipv4 = 0x7f000001;
  BucketUsage usage{10, 20, 60};
  assert(cache.GetBucketUsage(0, usage).code == KYTESTORE_CLOSED);
  assert(usage.user_written_bytes == 10 && usage.logical_bytes == 20 && usage.physical_bytes == 60);
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.capacity_bytes = 1;
  options.bucket_count = 1;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.shard_count = UINT16_MAX;
  options.bucket_count = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.bucket_count = 1;
  options.wait_ms = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.wait_ms = 30000;
  options.peer.workers = 40;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.peer.workers = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_CLOSED);
  options.recovery_policy = static_cast<RecoveryPolicy>(77);
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.recovery_policy = RecoveryPolicy::kCleanStart;
  assert(cache.Initialize(blob, options).code == KYTESTORE_UNSUPPORTED);
  options.shard_count = 1;
  options.peer.read_only = true;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.peer.read_only = false;
  assert(cache.Initialize(blob, options).code == KYTESTORE_CLOSED);
  assert(options.replica_type == ReplicaType::Replica && !options.replica_count);
  assert(options.memtable_bytes == (128u << 20) && options.max_memory_bytes == (512u << 20));
  assert(options.blob_threshold_bytes == (16u << 10) && options.compression == Compression::kSnappy);
  // A closed Blob SDK distinguishes local validation errors from configurations that reach descriptor lookup.
  auto invalid = [&](const Options& candidate) {
    assert(cache.Initialize(blob, candidate).code == KYTESTORE_INVALID_ARGUMENT && !cache.DescriptorId().low);
  };
  Options local = options;
  for (auto field : {&EvictionOptions::interval_ms, &EvictionOptions::buckets_per_round,
                     &EvictionOptions::keys_per_batch, &EvictionOptions::low_watermark_percent}) {
    local.eviction = {};
    local.eviction.*field = 0;
    invalid(local);
  }
  for (auto field : {&Options::l0_file_trigger, &Options::compaction_threads}) {
    local = options;
    local.*field = 0;
    invalid(local);
    local.*field = 65536;
    invalid(local);
  }
  assert(options.sst_bytes == (128u << 20) && options.num_levels == 4);
  local = options;
  local.num_levels = 1;
  invalid(local);
  local.num_levels = 17;
  invalid(local);
  local = options;
  local.sst_bytes = 65535;
  invalid(local);
  local.sst_bytes = (64ULL << 30) + 1;
  invalid(local);
  local = options;
  local.compression = static_cast<Compression>(123);
  invalid(local);
  local = options;
  local.compaction_threads = 129;
  invalid(local);
  local.compaction_threads = 1;
  local.num_levels = 3;
  local.sst_bytes = 64u << 10;
  local.compression = Compression::kNone;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  assert(options.l0_file_trigger == 8 && options.compaction_threads == 2 &&
         options.eviction.delete_flush_interval_ms == 30000);
  local = options;
  local.eviction.keys_per_batch = 65537;
  invalid(local);
  local.eviction.keys_per_batch = 65536;
  local.eviction.high_watermark_percent = 101;
  invalid(local);
  local.eviction.high_watermark_percent = local.eviction.low_watermark_percent;
  invalid(local);
  --local.eviction.high_watermark_percent;
  invalid(local);
  local.eviction.high_watermark_percent = 100;
  local.eviction.delete_flush_interval_ms = 0;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  local = options;
  local.memtable_bytes = (64u << 10) - 1;
  invalid(local);
  local.memtable_bytes = 64u << 10;
  local.max_memory_bytes = (4u << 20) - 1;
  invalid(local);
  local.max_memory_bytes = 4u << 20;
  local.blob_threshold_bytes = 0;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  local.memtable_bytes = local.max_memory_bytes / 2 + 1;
  invalid(local);
  local = options;
  local.max_memory_bytes = UINT64_MAX;
  invalid(local);
  local = options;
  local.blob_threshold_bytes = UINT64_MAX;
  invalid(local);
  local = options;
  for (uint16_t copies : {1, 2, 3, 10, 64}) {
    local.replica_count = copies;
    assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  }
  local.replica_count = 65;
  invalid(local);
  local.replica_count = 1;
  local.ec = {2, 1, 0};
  invalid(local);
  local.replica_type = ReplicaType::EcAw;
  invalid(local);
  local.replica_count = 0;
  for (const auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    local.replica_type = type;
    for (const auto ec : {EcLayout{1, 1, 0}, EcLayout{2, 0, 0}, EcLayout{2, 3, 0}, EcLayout{63, 2, 0},
                          EcLayout{2, 1, 3}, EcLayout{2, 1, 32u << 20}}) {
      local.ec = ec;
      invalid(local);
    }
    local.ec = {};
    assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  }
  local.replica_type = static_cast<ReplicaType>(2);
  invalid(local);
  cache.Close();
  cache.Close();
}
int main(int argc, char** argv) {
  if (argc == 1) {
    EntryContract();
    return 0;
  }
  if (argc != 8 && argc != 13 && argc != 20) return 2;
  Sdk sdk;
  Cache cache;
  Options o;
  assert(sdk.Initialize({argv[1], 3000}).ok());
  o.namespace_id = std::stoul(argv[2]);
  o.capacity_bytes = std::stoull(argv[3]);
  o.shard_count = std::stoul(argv[6]);
  o.bucket_count = std::stoul(argv[7]);
  if (argc >= 13) {
    o.replica_count = std::stoul(argv[8]);
    const std::string layout(argv[9]);
    if (layout == "aw" || layout == "uaw") {
      o.replica_type = layout == "aw" ? ReplicaType::EcAw : ReplicaType::EcUaw;
      o.ec = {2, 1, 0};
    } else if (layout != "replica")
      return 2;
    o.memtable_bytes = std::stoull(argv[10]);
    o.max_memory_bytes = std::stoull(argv[11]);
    o.blob_threshold_bytes = std::stoull(argv[12]);
  }
  if (argc == 20) {
    auto& e = o.eviction;
    e.interval_ms = std::stoul(argv[13]);
    e.buckets_per_round = std::stoul(argv[14]);
    e.keys_per_batch = std::stoul(argv[15]);
    e.high_watermark_percent = std::stoul(argv[16]);
    e.low_watermark_percent = std::stoul(argv[17]);
    o.l0_file_trigger = std::stoul(argv[18]);
    e.delete_flush_interval_ms = std::stoul(argv[19]);
  }
  o.peer.bind_ipv4 = o.peer.advertise_ipv4 = 0x7f000001;
  o.peer.lease_ms = 600;
  o.peer.read_only = std::string_view(argv[4]) == "reader";
  const std::string mode = argv[5];
  if (mode == "wide-peer") o.peer.max_message_bytes = 2U << 20;
  if (mode == "clean") o.recovery_policy = RecoveryPolicy::kCleanStart;
  const std::string group = "cache";
  const std::string prefix = "__kytestore_cache/descriptor/";
  const bool bad_head = mode == "incomplete-head" || mode == "legacy-head" || mode == "invalid-layout";
  if (mode == "hold-grant" || mode == "hold-published" || bad_head) {
    kytestore_lease_state_t grant{};
    assert(sdk.AcquireLease(o.namespace_id, group, 5701, mode == "hold-published" ? 15000 : 900, grant).ok());
    if (mode != "hold-published") {
      BlobId partial{};
      auto name = prefix + std::to_string(grant.fence);
      BlobCreateOptions opts{};
      opts.blob_name = name;
      opts.capacity_bytes = 512;
      opts.namespace_id = o.namespace_id;
      assert(sdk.CreateBlob(opts, partial).ok());
      if (bad_head) {
        if (mode != "incomplete-head") {
          // A v4 descriptor must persist an explicit copy count, even if the creator requested defaults.
          std::string bytes = mode == "legacy-head" ? "KyteStoreCache/3\n" : "KyteStoreCache/4\n";
          bytes += std::to_string(o.namespace_id) + "\n1048576\n2\n128\n";
          if (mode == "invalid-layout") bytes += "1\n0\n0\n0\n0\n";
          BlobHandle writer;
          BlobAppendResult result;
          uint64_t end = 0;
          assert(sdk.OpenBlob(partial, BlobOpenMode::Append, writer).ok());
          assert(writer.Append(bytes, result).ok() && writer.Sync(end).ok() && end == bytes.size());
          assert(writer.Close().ok());
        }
        assert(sdk.PublishLeaseHead(o.namespace_id, group, grant, partial).ok());
        assert(sdk.ReleaseLease(o.namespace_id, group, grant).ok());
        return 0;
      }
    } else {
      assert(grant.head.low && sdk.PublishLeaseHead(o.namespace_id, group, grant, grant.head).ok());
    }
    std::cout << "holding " << grant.fence << std::endl;
    std::string line;
    std::getline(std::cin, line);
    return 0;
  }
  if (mode == "namespace") {
    auto s = sdk.CreateNamespace(o.namespace_id, "cache-test-" + std::to_string(o.namespace_id));
    return s.ok() ? 0 : 1;
  }
  if (mode == "rename") assert(sdk.RenameNamespace(o.namespace_id, "renamed-cache").ok());
  if (mode == "stale-map") assert(ArmFileFault("stale-map"));
  if (mode == "lose-second") assert(ArmFileFault("lose-second"));
  if (mode == "block-native") assert(ArmFileFault("block"));
  if (mode == "fail-restore") assert(ArmFileFault("unavailable"));
  auto s = cache.Initialize(sdk, o);
  if (!s.ok()) {
    std::cerr << "initialize ns=" << o.namespace_id << " status=" << s.code << " cause=" << s.cause_code << " "
              << s.message << "\n";
    std::cout << "error " << s.code << std::endl;
    return 0;
  }
  BucketUsage usage{11, 22, 66};
  assert(cache.GetBucketUsage(o.bucket_count, usage).code == KYTESTORE_OUT_OF_RANGE);
  uint64_t route = 29;
  assert(cache.BucketOwner(o.bucket_count, route).code == KYTESTORE_OUT_OF_RANGE && route == 29);
  assert(usage.user_written_bytes == 11 && usage.logical_bytes == 22 && usage.physical_bytes == 66);
  auto info = cache.Info();
  auto id = cache.DescriptorId();
  std::cout << "open " << id.high << " " << id.low << " " << info.sdk_id << " " << info.shard_id << std::endl;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_ALREADY_EXISTS);
  std::string bytes = "untouched";
  bool found = false;
  ShardSnapshot initial;
  assert(cache.LocalShard(initial).ok() && initial.sdk_id == info.sdk_id && initial.shard_id == info.shard_id);
  std::future<Status> pending;
  std::atomic<bool> writing{false};
  std::vector<std::future<uint64_t>> writers;
  const auto stop_writers = [&] {
    writing = false;
    uint64_t successes = 0;
    for (auto& writer : writers) successes += writer.get();
    writers.clear();
    return successes;
  };
  for (std::string command; std::getline(std::cin, command);) {
    std::istringstream args(command);
    std::string verb, key, value;
    uint64_t ttl = 0;
    args >> verb >> key;
    auto io = TakeForegroundIo();
    if (verb == "usage") {
      auto status = cache.GetBucketUsage(std::stoul(key), usage);
      std::cout << "usage " << status.code << " " << usage.user_written_bytes << " " << usage.logical_bytes << " "
                << usage.physical_bytes << std::endl;
      continue;
    }
    if (verb == "ns-usage") {
      NamespaceUsage ns;
      auto status = sdk.GetNamespaceUsage(o.namespace_id, ns);
      std::cout << "ns-usage " << status.code << " " << ns.logical_bytes << " " << ns.physical_bytes << std::endl;
      continue;
    }
    if (verb == "pressure-start") {
      assert(!writing.exchange(true));
      for (unsigned i = 0; i < 6; ++i) {
        writers.push_back(std::async(std::launch::async, [&, i] {
          uint64_t written = 0;
          for (unsigned n = i; writing; ++n) {
            auto k = "k" + std::to_string(10 + n % 90);
            if (Cache::BucketForKey(k, o.bucket_count) != 0) continue;
            auto result = cache.Put(k, "9");
            if (result.code == KYTESTORE_BUSY || result.code == KYTESTORE_CONFLICT) break;
            assert(result.ok());
            ++written;
          }
          return written;
        }));
      }
      std::cout << "started" << std::endl;
      continue;
    }
    if (verb == "pressure-stop") {
      std::cout << "writes " << stop_writers() << std::endl;
      continue;
    }
    if (verb == "eviction") {
      EvictionStats stats;
      assert(cache.GetEvictionStats(stats).ok());
      std::cout << "eviction " << stats.rounds << " " << stats.buckets_visited << " " << stats.expired_keys << " "
                << stats.evicted_keys << " " << stats.pressure_puts << " " << stats.compactions << " " << stats.failures
                << std::endl;
      continue;
    }
    if (verb == "peer-calls") {
      std::cout << "calls " << PeerCalls() << std::endl;
      continue;
    }
    if (verb == "block-put") {
      args >> value;
      assert(!pending.valid() && ArmFileFault("block-peer"));
      pending = std::async(std::launch::async, [&, key, value] { return cache.Put(key, value); });
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-put") {
      ResumeSync();
      std::cout << "status " << pending.get().code << std::endl;
      continue;
    }
    if (verb == "binary") {
      key.append("\0x", 2);
      const std::string payload("a\0b\xff", 4);
      assert(cache.Put(key, payload).ok());
      assert(cache.Get(key, bytes).ok() && bytes == payload);
      assert(cache.Put(key, {}).ok() && cache.Get(key, bytes).ok() && bytes.empty());
      assert(cache.Delete(key).ok());
      std::cout << "binary " << Cache::BucketForKey(key, o.bucket_count) << std::endl;
      continue;
    }
    if (verb == "owner") {
      uint64_t owner = UINT64_MAX;
      auto status = cache.BucketOwner(std::stoul(key), owner);
      assert(status.ok() || owner == UINT64_MAX);
      std::cout << "owner " << status.code << " " << owner << std::endl;
      continue;
    }
    if (verb == "local") {
      ShardSnapshot snapshot;
      assert(cache.LocalShard(snapshot).ok());
      std::cout << "local " << snapshot.shard_id << " " << snapshot.revision << " " << snapshot.fence;
      for (auto b : snapshot.buckets) std::cout << " " << b;
      std::cout << std::endl;
      continue;
    }
    if (verb == "counters") {
      auto c = ShardCounters();
      std::cout << "counters " << c.grants << " " << c.renewals << " " << c.bindings << " " << c.releases << std::endl;
      continue;
    }
    if (verb == "move") {
      uint64_t expected = std::stoull(key), revision = UINT64_MAX;
      args >> value;
      std::vector<BucketMove> moves;
      BucketMove move{};
      while (args >> move.bucket_id >> move.from_shard >> move.to_shard) moves.push_back(move);
      s = cache.ReassignBuckets(expected, value, moves, revision);
      if (!s.ok()) assert(revision == UINT64_MAX);
      std::cout << "move " << s.code << " " << (s.ok() ? revision : 0) << std::endl;
      continue;
    }
    if (verb == "transfers") {
      const auto t = TransferCounters();
      std::cout << "transfers " << t.read_bytes << " " << t.appends << " " << t.syncs << std::endl;
      continue;
    }
    if (verb == "io") {
      std::cout << "io " << io.inspections << " " << io.reads << " " << io.appends << " " << io.syncs << " "
                << io.mutations << " " << io.lists << std::endl;
      continue;
    }
    if (verb == "put" || verb == "del" || verb == "touch" || verb == "flush") {
      if (verb == "put") {
        args >> value >> ttl;
        s = cache.Put(key, value, ttl);
      } else if (verb == "del")
        s = cache.Delete(key);
      else if (verb == "touch") {
        args >> ttl;
        s = cache.Touch(key, ttl);
      } else
        s = cache.Flush();
      if (!s.ok())
        std::cerr << verb << " ns=" << o.namespace_id << " status=" << s.code << " cause=" << s.cause_code << " "
                  << s.message << "\n";
      std::cout << "status " << s.code << std::endl;
      continue;
    }
    if (verb == "get" || verb == "exist") {
      if (verb == "get") {
        bytes = "unchanged";
        s = cache.Get(key, bytes);
        assert(s.ok() || bytes == "unchanged");
        std::cout << "get " << s.code << " " << (s.ok() ? bytes : "0") << std::endl;
      } else {
        found = true;
        s = cache.Exist(key, found);
        assert(s.ok() || found);
        std::cout << "exist " << s.code << " " << (s.ok() && found) << std::endl;
      }
      continue;
    }
    if (verb == "files" || verb == "damage-blob") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      const auto prefix = "__kytestore_cache/bucket/" + text + "/0/";
      BlobListPage page;
      assert(sdk.ListBlobs(prefix, "", 64, page, o.namespace_id).ok() && !page.has_more);
      unsigned tables = 0, blobs = 0, heads = 0;
      BlobId blob{};
      const auto copies = o.replica_count ? o.replica_count : KYTESTORE_BLOB_DEFAULT_REPLICA_COUNT;
      BlobStat stat;
      assert(sdk.StatBlob(id, stat).ok() && stat.replica_type == ReplicaType::Replica && stat.replica_count == copies);
      for (const auto& e : page.entries) {
        auto status = sdk.StatBlob(e.id, stat);
        if (status.code == KYTESTORE_NOT_FOUND) continue;  // GC can retire a listed directory before Stat.
        assert(status.ok());
        if (e.name.starts_with(prefix + "directory/")) {
          assert(stat.replica_type == ReplicaType::Replica && stat.replica_count == copies);
          ++heads;
          continue;
        }
        if (e.name.starts_with(prefix + "blob/")) {
          ++blobs;
          blob = e.id;
        } else {
          assert(e.name.starts_with(prefix + "sst/"));
          ++tables;
        }
        assert(stat.replica_type == o.replica_type);
        if (o.replica_type == ReplicaType::Replica) {
          assert(stat.replica_count == copies);
        } else {
          assert(stat.replica_count == 0 && stat.ec.data_units == 2 && stat.ec.parity_units == 1);
          if (o.replica_type == ReplicaType::EcAw) assert(stat.used_size_bytes % stat.ec.stripe_size_bytes == 0);
        }
      }
      if (verb == "damage-blob") {
        assert(blob.low);
        std::cout << "status " << sdk.TruncateBlob(blob, 0).code << std::endl;
      } else
        std::cout << "files " << tables << " " << blobs << " " << heads << std::endl;
      continue;
    }
    if (verb == "sst-ids" || verb == "damage-table") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      BlobListPage page;
      assert(sdk.ListBlobs("__kytestore_cache/bucket/" + text + "/0/sst/", "", 64, page, o.namespace_id).ok());
      if (verb == "damage-table") {
        assert(!page.entries.empty());
        s = sdk.TruncateBlob(page.entries.front().id, 0);
        std::cout << "status " << s.code << std::endl;
      } else {
        std::cout << "sst";
        for (const auto& entry : page.entries) std::cout << " " << entry.id.low;
        std::cout << std::endl;
      }
      continue;
    }
    if (verb == "head" || verb == "damage-directory") {
      std::string text;
      assert(FormatBlobId(id, text).ok());
      kytestore_lease_state_t head{};
      s = sdk.InspectLease(o.namespace_id, "cache-bucket/" + text + "/0", head);
      if (verb == "damage-directory") {
        assert(s.ok() && head.head.low && head.head.low != id.low);
        s = sdk.TruncateBlob(head.head, 0);
        std::cout << "status " << s.code << std::endl;
        continue;
      }
      std::cout << "head " << s.code << " " << head.fence << " " << head.head.high << " " << head.head.low << std::endl;
      continue;
    }
    if (verb == "wait-sync") {
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-sync") {
      ResumeSync();
      std::cout << "resumed" << std::endl;
      continue;
    }
    if (verb == "block-flush") {
      assert(!pending.valid() && ArmFileFault("block"));
      pending = std::async(std::launch::async, [&] { return cache.Flush(); });
      assert(WaitForBlockedSync());
      std::cout << "blocked" << std::endl;
      continue;
    }
    if (verb == "resume-flush") {
      ResumeSync();
      std::cout << "status " << pending.get().code << std::endl;
      continue;
    }
    if (verb == "fault") {
      assert(ArmFileFault(key));
      std::cout << "armed 1" << std::endl;
      continue;
    }
    if (verb == "bulk-put" || verb == "bulk-get") {
      size_t length = 768 * 1024;
      if (args >> length) assert(length <= (16u << 20));
      std::string expected(length, 'x');
      // Fixed incompressible data keeps fragmentation and EC tail tests meaningful with Snappy enabled.
      uint32_t seed = 777;
      for (auto& ch : expected) {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        ch = static_cast<char>(seed);
      }
      s = verb == "bulk-put" ? cache.Put(key, expected) : cache.Get(key, bytes);
      std::cout << "bulk " << s.code << " " << (s.ok() && (verb == "bulk-put" || bytes == expected)) << std::endl;
      continue;
    }
    if (verb == "timing") {
      using Clock = std::chrono::steady_clock;
      std::cout << "timing";
      for (bool writing : {true, false}) {
        std::vector<int64_t> samples;
        for (int i = 0; i != 100; ++i) {
          auto name = "bench-" + std::to_string(i);
          auto begin = Clock::now();
          s = writing ? cache.Put(name, std::string(1024, '1')) : cache.Get(name, value);
          assert(s.ok() && (writing || value == std::string(1024, '1')));
          samples.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count());
        }
        std::sort(samples.begin(), samples.end());
        std::cerr << (writing ? "put" : "get") << " p50=" << samples[49] << "us p99=" << samples[98] << "us\n";
        std::cout << " " << samples[49] << " " << samples[98];
      }
      auto begin = Clock::now();
      assert(cache.Flush().ok());
      std::cout << " " << std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count()
                << std::endl;
      continue;
    }
    if (command == "snapshot") {
      TopologySnapshot snap;
      assert(cache.Topology(snap).ok());
      std::cout << "members " << snap.Members().size();
      for (unsigned i = 0; i < 2; ++i) {
        auto* m = snap.Writer(i);
        std::cout << " " << (m ? m->sdk_id : 0);
      }
      std::cout << std::endl;
    } else if (command == "candidates") {
      BlobListPage page;
      assert(sdk.ListBlobs(prefix, "", 64, page, o.namespace_id).ok());
      std::cout << "candidates " << page.entries.size() << std::endl;
    } else
      break;
  }
  stop_writers();
  cache.Close();
  return 0;
}

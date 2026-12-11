#include <algorithm>
#include <cassert>
#include <chrono>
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
  assert(options.recovery_policy == RecoveryPolicy::kBestEffort);
  std::string bytes = "keep";
  bool found = true;
  TopologySnapshot snapshot;
  assert(cache.Topology(snapshot).code == KYTESTORE_CLOSED && !cache.DescriptorId().low);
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
  cache.Close();
  cache.Close();
}
int main(int argc, char** argv) {
  if (argc == 1) {
    EntryContract();
    return 0;
  }
  if (argc != 8) return 2;
  Sdk sdk;
  Cache cache;
  Options o;
  assert(sdk.Initialize({argv[1], 3000}).ok());
  o.namespace_id = std::stoul(argv[2]);
  o.capacity_bytes = std::stoull(argv[3]);
  o.shard_count = std::stoul(argv[6]);
  o.bucket_count = std::stoul(argv[7]);
  o.peer.bind_ipv4 = o.peer.advertise_ipv4 = 0x7f000001;
  o.peer.lease_ms = 600;
  o.peer.read_only = std::string_view(argv[4]) == "reader";
  const std::string mode = argv[5];
  if (mode == "clean") o.recovery_policy = RecoveryPolicy::kCleanStart;
  const std::string group = "cache";
  const std::string prefix = "__kytestore_cache/descriptor/";
  if (mode == "hold-grant" || mode == "hold-published" || mode == "incomplete-head") {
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
      if (mode == "incomplete-head") {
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
  auto s = cache.Initialize(sdk, o);
  if (!s.ok()) {
    std::cout << "error " << s.code << std::endl;
    return 0;
  }
  BucketUsage usage{11, 22, 66};
  assert(cache.GetBucketUsage(o.bucket_count - 1, usage).code == KYTESTORE_UNSUPPORTED);
  assert(cache.GetBucketUsage(o.bucket_count, usage).code == KYTESTORE_OUT_OF_RANGE);
  assert(usage.user_written_bytes == 11 && usage.logical_bytes == 22 && usage.physical_bytes == 66);
  auto info = cache.Info();
  auto id = cache.DescriptorId();
  std::cout << "open " << id.high << " " << id.low << " " << info.sdk_id << " " << info.shard_id << std::endl;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_ALREADY_EXISTS);
  std::string bytes = "untouched";
  bool found = false;
  if (o.shard_count != 1 || o.bucket_count != 1) {
    assert(cache.Get("x", bytes).code == KYTESTORE_UNSUPPORTED && bytes == "untouched");
    assert(cache.Put("x", "v").code == KYTESTORE_UNSUPPORTED && cache.Delete("x").code == KYTESTORE_UNSUPPORTED);
    assert(cache.Touch("x", 9).code == KYTESTORE_UNSUPPORTED && cache.Exist("x", found).code == KYTESTORE_UNSUPPORTED &&
           !found);
  }
  for (std::string command; std::getline(std::cin, command);) {
    std::istringstream args(command);
    std::string verb, key, value;
    uint64_t ttl = 0;
    args >> verb >> key;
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
      if (!s.ok()) std::cerr << command << " " << s.message << "\n";
      std::cout << "status " << s.code << std::endl;
      continue;
    }
    if (verb == "get" || verb == "exist") {
      if (verb == "get") {
        s = cache.Get(key, bytes);
        std::cout << "get " << s.code << " " << (s.ok() ? bytes : "0") << std::endl;
      } else {
        s = cache.Exist(key, found);
        std::cout << "exist " << s.code << " " << (s.ok() && found) << std::endl;
      }
      continue;
    }
    if (verb == "fill") {
      // Force a native MemTable flush with a bounded number of live keys, without calling Cache::Flush.
      const std::string payload(1 << 20, 'x');
      for (unsigned i = 0; i < 80; ++i) {
        s = cache.Put("hot", payload);
        if (!s.ok()) break;
      }
      std::cout << "status " << s.code << std::endl;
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
    if (verb == "fault") {
      assert(ArmFileFault(key));
      std::cout << "armed 1" << std::endl;
      continue;
    }
    if (verb == "bulk-put" || verb == "bulk-get") {
      std::string expected(768 * 1024, 'x');
      for (size_t i = 0; i < expected.size(); ++i) expected[i] = static_cast<char>(i * 37);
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
        auto* m = snap.BucketOwner(i);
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
  cache.Close();
  return 0;
}

#include <cassert>
#include <iostream>

#include "kytestore/cache/cache.h"
using namespace kytestore;
using namespace kytestore::cache;

static void EntryContract() {
  Sdk blob;
  Cache cache;
  Options options;
  std::string bytes = "keep";
  bool found = true;
  TopologySnapshot snapshot;
  assert(cache.Topology(snapshot).code == KYTESTORE_CLOSED && !cache.DescriptorId().low);
  assert(cache.Get("k", bytes).code == KYTESTORE_CLOSED && bytes == "keep");
  assert(cache.Exist("k", found).code == KYTESTORE_CLOSED && found);
  assert(cache.Delete("k").code == KYTESTORE_CLOSED && cache.Touch("k", 50).code == KYTESTORE_CLOSED);
  assert(cache.Put("k", "v", 100).code == KYTESTORE_CLOSED);
  options.peer.advertise_ipv4 = 0x7f000001;
  options.directory = "a";
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.capacity_bytes = 1;
  options.bucket_count = 1;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.shard_count = UINT16_MAX;
  options.bucket_count = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.bucket_count = 1;
  options.directory = "a/../b";
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.directory = "///./";
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.directory = std::string(124, 'x');
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.directory = "a//./b";
  options.peer.workers = 40;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.peer.workers = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_CLOSED);
  cache.Close();
  cache.Close();
}
int main(int argc, char** argv) {
  if (argc == 1) {
    EntryContract();
    return 0;
  }
  if (argc != 7 && argc != 9) return 2;
  Sdk sdk;
  Cache cache;
  Options o;
  assert(sdk.Initialize({argv[1], 3000}).ok());
  o.directory = argv[2];
  o.namespace_id = std::stoul(argv[3]);
  o.capacity_bytes = std::stoull(argv[4]);
  o.shard_count = argc == 9 ? std::stoul(argv[7]) : 2;
  o.bucket_count = argc == 9 ? std::stoul(argv[8]) : 128;
  o.peer.bind_ipv4 = o.peer.advertise_ipv4 = 0x7f000001;
  o.peer.lease_ms = 600;
  o.peer.read_only = std::string_view(argv[5]) == "reader";
  const std::string mode = argv[6];
  const auto group = "cache/" + o.directory;
  const auto prefix = "__kytestore_cache/" + std::to_string(group.size()) + "/" + group + "/descriptor/";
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
    auto s = sdk.CreateNamespace(o.namespace_id, "cache-test");
    return s.ok() ? 0 : 1;
  }
  auto s = cache.Initialize(sdk, o);
  if (!s.ok()) {
    std::cout << "error " << s.code << std::endl;
    return 0;
  }
  auto info = cache.Info();
  auto id = cache.DescriptorId();
  std::cout << "open " << id.high << " " << id.low << " " << info.sdk_id << " " << info.shard_id << std::endl;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_ALREADY_EXISTS);
  std::string bytes = "untouched";
  bool found = false;
  assert(cache.Get("x", bytes).code == KYTESTORE_UNSUPPORTED && bytes == "untouched");
  assert(cache.Put("x", "v").code == KYTESTORE_UNSUPPORTED && cache.Delete("x").code == KYTESTORE_UNSUPPORTED);
  assert(cache.Touch("x", 9).code == KYTESTORE_UNSUPPORTED && cache.Exist("x", found).code == KYTESTORE_UNSUPPORTED &&
         !found);
  for (std::string command; std::getline(std::cin, command);) {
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

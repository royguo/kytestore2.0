
#include <kytestore/kitecache/kitecache.h>

#include <charconv>
#include <iostream>
#include <string>

static bool Check(const char* op, const kytestore::Status& s) {
  if (s.ok()) return true;
  std::cerr << op << " failed with code " << s.code << " " << s.message << '\n';
  return false;
}

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  kytestore::kitecache::KiteCacheOptions options;
  const std::string_view ns(argv[2]);
  const auto end = ns.data() + ns.size();
  const auto parsed = std::from_chars(ns.data(), end, options.namespace_id);
  if (parsed.ec != std::errc{} || parsed.ptr != end || !options.namespace_id) {
    std::cerr << "Use an existing nonzero test namespace ID.\n";
    return 2;
  }
  options.capacity_bytes = 1ULL << 30;
  options.shard_count = 1;
  options.bucket_count = 8;
  options.peer.bind_ipv4 = options.peer.advertise_ipv4 = 0x7f000001;  // One host for this example.

  kytestore::Sdk sdk;
  kytestore::kitecache::KiteCache cache;
  if (!Check("SDK initialization", sdk.Initialize({argv[1], 3000})) ||
      !Check("KiteCache initialization", cache.Initialize(sdk, options)))
    return 1;

  // Use this registration's namespace-local ID so another run never overwrites this key.
  const auto key = "kitecache-example-" + std::to_string(cache.Info().sdk_id);
  const auto bucket = cache.BucketForKey(key, options.bucket_count);
  std::string value;
  bool found = false;
  kytestore::kitecache::BucketUsage usage;
  if (!Check("Put", cache.Put(key, "hello", 60000)) || !Check("Get", cache.Get(key, value)) || value != "hello" ||
      !Check("Touch", cache.Touch(key, 120000)) || !Check("Flush", cache.Flush()) ||
      !Check("GetBucketUsage", cache.GetBucketUsage(bucket, usage)) || !Check("Delete", cache.Delete(key)) ||
      !Check("Exist", cache.Exist(key, found)) || found || !Check("Flush", cache.Flush()))
    return 1;

  std::cout << "bucket=" << bucket << " value=" << value << " user_bytes_before_delete=" << usage.user_written_bytes
            << " exists_after_delete=" << std::boolalpha << found << '\n';
  cache.Close();
}

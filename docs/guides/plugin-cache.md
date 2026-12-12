# Initialize a Cache instance

From a checkout with a built KyteStore SDK, run the plugin driver.

```sh
./build_plugins.sh --plugin cache
```

The command installs the public header, static library and CMake package under `output/cache/`. Provide that prefix and the matching SDK prefix to the application build, then link `KyteStore::cache`. [External C++ example](../../plugin/cache/README.md)

Use an existing business namespace and provide total capacity in bytes, shard count and bucket count. Shard count accepts 1 through 65,535. Each business namespace in a physical cluster has one instance. A routable advertised IPv4 address is required for each SDK. An ephemeral TCP port is allocated by default.

A writable opener creates the descriptor using the default three Blob replicas. Run three writable CS placements for first initialization. A second opener with the same geometry joins the existing instance. A mismatch returns `CONFLICT` before receiving a peer identity. If the descriptor has been committed and local listener startup fails, fix the listener configuration and reopen the instance. The durable configuration remains available.

Set `options.peer.read_only = 1` for an existing instance. A reader can wait for an active initializer and receives `NOT_FOUND` if no instance or initializer exists. On success, `Info()` returns this SDK's ID and shard. `Topology(snapshot)` retrieves current members. `snapshot.Writer(shard)` returns the elected writer for that shard or a null pointer for a vacancy. Use `Cache::BucketOwner` for a local routing hint including temporary takeover and `LocalShard` for the complete set of buckets currently served by this SDK. Snapshot pointers remain valid for the lifetime of that snapshot. Process death becomes visible after lease expiry and snapshot refresh.

[Shared SDK protocol and acceptance cases](../design/plugin-runtime.md)

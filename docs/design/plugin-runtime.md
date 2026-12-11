# Plugin runtime acceptance

## RootServer plugin topology

A plugin selects a group within a business namespace and supplies the required shard count (1 through 65,535). RS assigns a monotonically increasing SDK ID in that scope and a zero-based shard ID. Join prefers shards without a writable member for a writer, then less populated shards. Readers also count toward membership. On each shard the oldest live writable SDK is the writer. Read-only members never become writers. Losing a lease makes that membership ineligible at the store clock deadline.

The [directory](../../src/rootserver/topology/directory.cc) applies one serializable transaction against SQL or FoundationDB. Both store the scope configuration, registration receipts and individual member rows. The permanent high-water mark prevents reusing an SDK ID after all members have left. Join retries reuse a private incarnation, and retrying a renewal sequence never extends a lease twice. Renew and leave access only that member. Join and list scan the group. The limit is 65,535 live members per group, and registration receipts consume storage for the lifetime of the group.

The [public topology facade](../../include/kytestore/cpp/topology.h) exposes Join, Renew, Leave and List. A snapshot provides lookup by SDK ID, shard writer and bucket owner. A bucket's home shard is its zero-based number modulo the configured shard count. Unowned home shards share their buckets across active writers in round-robin order. A fresh snapshot restores home ownership as shards return. A snapshot conveys routing information. A plugin requiring exclusive durable publication uses a fenced MS lease at the point of publication.

The [two-provider contract](../../tests/ut/common/plugin_topology_contract.h) reads and writes through two independent RS store handles. The [socket test](../../tests/ut/rootserver/directory_host_test.cc) exercises the public SDK with Cache disabled, namespace isolation, empty-shard takeover and renewal replay.

## Named resource leases

The MS names a resource by business namespace and an opaque resource name. A successful acquisition increases its permanent fencing token. Acquire and renew measure TTL in milliseconds on the metastore clock. The owner and token must both match for renewal, release or publication. Expiration takes effect at the exact deadline. The last published Blob pointer and token survive release, expiry and restart.

[Lease decisions](../../src/metaserver/lease/lease.cc) use the existing serializable MS catalog transaction. Its operation receipt and resource row commit together, so retrying the same RPC returns the original decision. A receipt describes a historical grant. The guarded publication validates the current grant in the same transaction that changes the pointer. A caller can finish an immutable Blob before publishing it and inspect the head after losing a reply. Releasing the same grant again succeeds until another acquisition. A failed release after publishing leaves the head intact. Other Blob writes have their usual writer semantics.

External consumers use the [public C ABI](../../include/kytestore/c/lease.h) or the lease methods on the [C++ SDK](../../include/kytestore/cpp/sdk.h). The [service contract](../../tests/ut/metaserver/lease_test.cc) exercises expiry, replay, takeover, stale publication and restart. The [host contract](../../tests/ut/rootserver/directory_host_test.cc) exercises all five public operations through the SDK, RS discovery and MS TCP protocol.

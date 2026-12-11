# Plugin runtime acceptance

## Named resource leases

The MS names a resource by business namespace and an opaque resource name. A successful acquisition increases its permanent fencing token. Acquire and renew measure TTL in milliseconds on the metastore clock. The owner and token must both match for renewal, release or publication. Expiration takes effect at the exact deadline. The last published Blob pointer and token survive release, expiry and restart.

[Lease decisions](../../src/metaserver/lease/lease.cc) use the existing serializable MS catalog transaction. Its operation receipt and resource row commit together, so retrying the same RPC returns the original decision. A receipt describes a historical grant. The guarded publication validates the current grant in the same transaction that changes the pointer. A caller can finish an immutable Blob before publishing it and inspect the head after losing a reply. Releasing the same grant again succeeds until another acquisition. A failed release after publishing leaves the head intact. Other Blob writes have their usual writer semantics.

External consumers use the [public C ABI](../../include/kytestore/c/lease.h) or the lease methods on the [C++ SDK](../../include/kytestore/cpp/sdk.h). The [service contract](../../tests/ut/metaserver/lease_test.cc) exercises expiry, replay, takeover, stale publication and restart. The [host contract](../../tests/ut/rootserver/directory_host_test.cc) exercises all five public operations through the SDK, RS discovery and MS TCP protocol.

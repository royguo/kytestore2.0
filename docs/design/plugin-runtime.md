# Plugin runtime acceptance

| Component | Decision it owns | Public boundary | Source |
|---|---|---|---|
| MetaServer named lease | Exclusive grant, monotonic fence and atomic head publication | Blob SDK lease calls | [MS lease](../../src/metaserver/lease/lease.cc) |
| RootServer topology | Namespace-local registration, lease expiry, member IDs and shard assignment | PluginTopology and its C ABI | [RS directory](../../src/rootserver/topology/directory.cc) |
| RootServer resource groups | Versioned, atomic ownership changes and durable retry decisions | ResourceTopology and its C ABI | [RS transactions](../../src/rootserver/topology/assignments.cc) |
| Blob SDK peer connections | Optional TCP listener, bounded pool and opaque payload dispatch | PeerConnection and its C ABI | [Peer runtime](../../src/sdk/peer/runtime.cc) |
| Cache plugin | Canonical instance directory, immutable capacity and geometry, explicit network startup | Cache::Initialize | [Cache entry point](../../plugin/cache/src/cache.cc) · [Cache directory](../../plugin/cache/src/directory.cc) |

## Cache instance initialization

The MS resource name and RS group share the canonical `cache/<directory>` name inside the business namespace. On a cold writable open, the SDK acquires a 15-second fenced lease and rechecks the head returned with the grant. The initializer creates a private candidate Blob for that generation, writes its versioned descriptor, syncs it and closes the writer. The MS transaction that accepts the matching grant and publishes the Blob ID makes the instance visible.

```mermaid
sequenceDiagram
    participant A as Writable Cache SDK
    participant B as Concurrent Cache SDK
    participant M as MS lease
    participant C as Blob storage
    participant R as RS topology
    A->>M: Inspect, then acquire a generation
    B->>M: Inspect the same namespace and directory
    M-->>B: Active initializer, head empty
    A->>C: Write descriptor, sync and close
    A->>M: Publish descriptor ID with owner and fence
    M-->>A: Publication committed
    A->>M: Release grant
    B->>M: Inspect again
    M-->>B: Published descriptor ID
    B->>C: Read descriptor and compare geometry
    A->>R: Join and obtain SDK ID and shard
    B->>R: Join after successful verification
```

An opener can read the committed head while the previous grant is still held. Unconfirmed publication triggers a head lookup. A stale initializer cannot publish after takeover. Writable opens can unlink older, unpublished candidates by both generation and Blob ID. Interruption can leave a private candidate until another writable opener runs. Read-only opens leave candidates untouched. The descriptor uses the Blob SDK's default three replicas. The directory wait budget covers waiting for another opener. Individual storage calls use the Blob SDK's own deadlines. Configuration and peer leases have separate lifetimes.

The [public Cache contract](../../plugin/cache/include/kytestore/cache/cache.h) requires capacity, shard count and bucket count. Only matching clients register. An application can inspect its descriptor ID, member identity and topology. KV operations are reserved and return `UNSUPPORTED` on an open handle.

## Reproduce acceptance

1. Run the repository unit suite with Cache disabled. `metaserver_service` covers lease transitions. `directory_host` covers public topology and peer networking over TCP. `schema_response` checks the SQL schema against a recorded PostgreSQL catalog. `postgres_metastore` exercises independent store instances on a private PostgreSQL server. [Unit test instructions](../../tests/README.md)
2. With an installed SDK, run `./build_plugins.sh --plugin cache`. Its standalone build uses public headers and runs the Cache entry contract. In-tree builds can explicitly select `-DKYTE_SDK_PLUGINS=cache`.
3. From the repository root, run `./plugin/cache/test-chaos.sh CORE_BUILD_DIR CACHE_BUILD_DIR` with built core service binaries, a built Cache test client, PostgreSQL tools and a local direct-I/O filesystem. The script runs RS, MS, three CS processes and independent Cache SDK processes in a disposable cluster. It tests concurrent creation, mismatched geometry, namespace isolation, read-only opening, abrupt member loss, shard refill, a crash with an unpublished candidate and publication surviving a held grant. [Fault scenarios](../../plugin/cache/tests/chaos.py)

## Blob SDK peer connections

An external plugin explicitly opens [PeerConnection](../../include/kytestore/cpp/peer.h) with its topology scope, advertised IPv4 address, limits and a binary request handler. The [C ABI](../../include/kytestore/c/peer.h) provides the same lifecycle. Opening binds a TCP listener, joins the RS directory and starts renewal. Plain Blob SDK initialization starts none of these. A process can open several isolated instances. Addresses are host-order IPv4 integers. Supply a routable advertised address for a multi-host deployment.

The [peer runtime](../../src/sdk/peer/runtime.cc) checks the physical cluster, business namespace, group, destination and live local grant before dispatch. A short-lived RS snapshot resolves sender and destination IDs. Routes and leases are scoped to the instance. The protocol assumes mutually trusted hosts on a private network. Application authentication is outside this trusted-network protocol.

The [outbound pool](../../src/sdk/peer/pool.cc) owns reusable sockets independently of RS, MS and CS connections. Total and per-destination limits bound concurrent calls. Saturation returns BUSY. The [listener](../../src/sdk/peer/listener.cc) uses one-shot epoll readiness, bounded workers and an independent inbound limit. Idle sockets release their slots. Each versioned, length-delimited response matches one request ID. After a possible send, a timeout or broken stream returns OUTCOME_UNKNOWN and closes the socket. A plugin that chooses to retry a mutation needs its own idempotency mechanism.

Handlers can run concurrently. The application quiesces outbound calls before closing a peer and keeps its callback context alive until close returns. The runtime joins its handlers, renewer and best-effort departure. RS expires abandoned members independently. The [SDK test](../../tests/ut/sdk/peer_connection_test.cc) uses real TCP sockets with Cache disabled, checking binary payloads, routing isolation, pool saturation, idle reclamation, lost replies, graceful departure and lease expiry.

## RootServer plugin topology

A plugin selects a group within a business namespace and supplies the required shard count (1 through 65,535). RS assigns a monotonically increasing SDK ID in that scope and a zero-based shard ID. Join prefers shards without a writable member for a writer, then less populated shards. Readers also count toward membership. On each shard the oldest live writable SDK is the writer. Read-only members never become writers. Losing a lease makes that membership ineligible at the store clock deadline.

The SDK and RS share [versioned protocol types](../../src/protocol/topology/types.h). The RS alone links the durable member codec and placement decisions. Its [directory](../../src/rootserver/topology/directory.cc) applies one serializable transaction against SQL or FoundationDB. Both store the scope configuration, registration receipts and individual member rows. The permanent high-water mark prevents reusing an SDK ID after all members have left. Join retries reuse a private incarnation, and retrying a renewal sequence never extends a lease twice. Renew and leave access only that member. Join and list scan the group. The limit is 65,535 live members per group, and registration receipts consume storage for the lifetime of the group.

The [public topology facade](../../include/kytestore/cpp/topology.h) exposes Join, Renew, Leave and List. A snapshot provides lookup by SDK ID, shard writer and bucket owner. A bucket's home shard is its zero-based number modulo the configured shard count. Unowned home shards share their buckets across active writers in round-robin order. A fresh snapshot restores home ownership as shards return. A snapshot conveys routing information. A plugin requiring exclusive durable publication uses a fenced MS lease at the point of publication.

The [SQL fault test](../../tests/ut/rootserver/plugin_topology_sql_test.cc) forces a serialization failure during commit and exercises receipt, lease and member corruption. A damaged row fails the snapshot with `CORRUPTION`. An RS still checking its schema reports an endpoint-scoped error so another ready RS can be tried.

The [two-provider contract](../../tests/ut/common/plugin_topology_contract.h) reads and writes through two independent RS store handles. The [socket test](../../tests/ut/sdk/plugin_topology_test.cc) exercises the public SDK with Cache disabled, namespace isolation, empty-shard takeover and renewal replay.

## Resource ownership and atomic transfers

A resource group is a stable logical owner in a physical cluster, business namespace and optional named directory. An empty directory selects the namespace's default map. Each 64-bit resource ID, including zero, belongs to at most one group. A successful first assignment establishes the destination group. Transferring or releasing its last resource leaves an existing group visible with an empty set. Group names and holdings survive SDK departures and RS restarts.

External plugins can use the installed C or C++ Blob SDK with RS alone. `ResourceTopology::ReadAssignments` returns a single revision. `snapshot.ResourcesOf("B")` returns B's sorted holdings, an empty vector for a known empty B, or a null pointer for an unknown group. `snapshot.OwnerOf(5)` returns the current owner or an empty view. Plugins choose how group names relate to their own execution roles. [Public C++ API](../../include/kytestore/cpp/resource_topology.h) · [C ABI](../../include/kytestore/c/resource_topology.h)

For example, given A holding 1–4 and B holding 5–7 at revision 1, the following single operation leaves A holding 1–7 and B holding an empty set at revision 2.

```cpp
kytestore::ResourceTopology topology(sdk, 42, "orders");
uint64_t committed = 0;
auto status = topology.TransferResources(1, "transfer-17", "B", "A", {5, 6, 7}, committed);
```

An empty source claims an unassigned resource. An empty destination releases it. The source must differ from the destination. `ApplyAssignments` can mix multiple source and destination groups in one batch. Each resource can appear once. The current limit is 1,024 resources per atomic request. Directory and group names accept up to 128 bytes. Request IDs accept 1–32 bytes and must be unique per logical operation in that map. All identifiers are byte-exact and exclude ASCII control characters.

RS verifies the expected revision and all expected source groups, then persists the owner roles, changed holdings, new revision and request receipt in one serializable transaction. A version or source conflict records the rejection and preserves every group's holdings. After a lost reply, retry the same request ID, expected revision and changes in any order. Even after further transfers, the original success returns its original revision and the original conflict stays a conflict. Reusing the ID for a different operation returns `CONFLICT`. Receipts and known groups are retained for the lifetime of the map.

SQL and FoundationDB use the existing RS topology storage. An owner group and a resource each have their own record. RS streams groups and resource IDs in bounded pages. The Blob SDK pins later pages to the first revision and returns `CONFLICT` if it changes during the read. The caller's previous snapshot stays intact. Resource ownership describes routing. A plugin protecting persistent side effects can fence them at publication.

The independently runnable `kytestore_ut --case resource_topology` exercises two RS instances and two public Blob SDK clients with a mock transactional store. The backend contract and the two-RS process test cover persistent decisions, simultaneous moves, dropped replies, empty groups and restart. [SDK and RS test](../../tests/ut/rootserver/resource_topology_test.cc) · [Process test](../../tests/ut/integration/rs_resource_topology.py)

## Named resource leases

The MS names a resource by business namespace and an opaque resource name. A successful acquisition increases its permanent fencing token. Acquire and renew measure TTL in milliseconds on the metastore clock. The owner and token must both match for renewal, release or publication. Expiration takes effect at the exact deadline. The last published Blob pointer and token survive release, expiry and restart.

[Lease decisions](../../src/metaserver/lease/lease.cc) use the existing serializable MS catalog transaction. Its operation receipt and resource row commit together, so retrying the same RPC returns the original decision. A receipt describes a historical grant. The guarded publication validates the current grant in the same transaction that changes the pointer. A caller can finish an immutable Blob before publishing it and inspect the head after losing a reply. Releasing the same grant again succeeds until another acquisition. A failed release after publishing leaves the head intact. Other Blob writes have their usual writer semantics.

External consumers use the [public C ABI](../../include/kytestore/c/lease.h) or the lease methods on the [C++ SDK](../../include/kytestore/cpp/sdk.h). The [service contract](../../tests/ut/metaserver/lease_test.cc) exercises expiry, replay, takeover, stale publication and restart. The [host contract](../../tests/ut/rootserver/directory_host_test.cc) exercises all five public operations through the SDK, RS discovery and MS TCP protocol.

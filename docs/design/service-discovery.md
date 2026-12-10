# Service discovery and startup configuration

The SDK, MetaServer and ChunkServer bootstrap from the RootServer addresses for one cluster. A seed is a hostname or IPv4 address and a nonzero TCP port. Supply up to 32 seeds as a YAML sequence or a comma-separated string. The first successful RS discovery binds the client to the physical cluster ID. RS supplies the live MS directory and disk locations. The SDK uses its existing endpoint pool for retries and failover. [RootServer membership and failover](rootserver.md)

## Configure the SDK

Each SDK instance can use a separate YAML file. Only `rootserver-endpoints` is required. Both public language interfaces initialize locally and first contact the cluster when an operation needs it.

```yaml
rootserver-endpoints:
  - "rs-a.example.net:9700"
  - "rs-b.example.net:9700"
io-threads: 2
max-inflight-rpcs: 128
```

| Language | From a file | From code |
| --- | --- | --- |
| C++17 | `sdk.InitializeFromFile("sdk.yml")` | Set `kytestore::SdkOptions::rootserver_endpoints` to `"rs-a.example.net:9700,rs-b.example.net:9700"` and call `sdk.Initialize(options)` |
| C11 | `kytestore_blob_client_init_from_file(path, &client)` with a borrowed string view and an initially null client | Set `kytestore_blob_sdk_options_t.rootserver_endpoints` and call `kytestore_blob_client_init`. Use `kytestore_blob_client_init_with_io_options` to supply I/O options too |

Every public SDK startup option is available in YAML. Use the public field name with hyphens in place of underscores. In addition to the fields above, the keys are `request-timeout-ms`, `read-source-timeout-ms`, `read-source-cooldown-ms`, `max-memory-bytes`, `read-timeout-ms`, `write-timeout-ms`, `connections-per-disk`, `max-ec-append-batch-bytes` and `transport-preference`. Both entry points use the same validation, units and defaults. An explicit missing file returns `NotFound`. Invalid YAML, unknown keys or invalid option values return `InvalidArgument`. [SDK contract](sdk.md)

### ChunkServer data transports

The default ChunkServer listens on TCP. Set `listen-transports` to `tcp`, `rdma` or `tcp,rdma` in its YAML or use `--listen-transports=...`. Each disk registers one identity, one service IP and the ports of its active listeners. RS and MS control RPCs use TCP in every mode.

| CS setting | Port assignment |
| --- | --- |
| `tcp` | `port` is the TCP data port. |
| `rdma` | Set `rdma-port` or use `port` for native RDMA. |
| `tcp,rdma` | `port` serves TCP. Set a distinct `rdma-port` for a stable RDMA endpoint. Zero selects an available RDMA port. |

Set `transport-preference: PREFER_RDMA` in SDK YAML to try the advertised RDMA port first. `PREFER_TCP` is the default. Either preference can use the other advertised transport. Each candidate must complete a disk identity handshake within the connection deadline. A fallback logs `chunk_transport_fallback` with the peer and reason. A successful handshake logs `chunk_transport_connected` with the selected transport. The connection pool reuses that stream. If an established RDMA stream fails, the next bind on that lane tries TCP first. A read can retry once within its remaining deadline. If a mutation has been sent and its reply is lost, the call returns `OutcomeUnknown`. A later connection can select a different transport.

C callers pass `KYTESTORE_PREFER_RDMA` to `kytestore_blob_client_init_with_transport`. C++ callers set `SdkOptions::transport_preference` to `TransportPreference::PreferRdma`. Java callers can use `BlobClient.Options.DEFAULT.withTransportPreference(BlobClient.TransportPreference.PREFER_RDMA)`. [SDK configuration](../../config/sdk.yml) · [ChunkServer configuration](../../config/chunkserver.yml)

Both listeners serve the same chunk store, RTC owner and admission limits. Enabling RDMA creates an accept coroutine. Photon polls RDMA completions on the existing owner, which consumes CPU when streams are active. For native RDMA, build both endpoints using `./build.sh --rdma` with Photon and rdma-core development libraries. The CS reserves `rdma-buffer-budget-mib` (default 64 MiB) in its memory plan for active RDMA connections. Each connection registers one local-write memory region with eight receive slots and five send slots, each holding up to 256 KiB plus a four-byte credit word (3.25 MiB + 52 bytes per connection). Reserve at least 4 MiB for one lane. The default 64 MiB admits 19 lanes. Raise the budget for a larger client population. Deploy a verbs provider matching the NIC and permit the service to lock registered memory. A dual-mode CS publishes its ports only after both are listening. Use the CS metrics `kytestore_chunkserver_transport_connections` and `kytestore_chunkserver_transport_connections_accepted_total` with the `transport` label to inspect actual usage.

The SDK sends Chunk RPC frames on a reliable-connected queue pair. Both endpoints prepost registered receive slots, return credit only after successful reposts, and gather or scatter all parts of the page vectors offered by the Chunk RPC handler. A 1 MiB Append with an 80-byte header takes five data SENDs at the 256 KiB negotiated message limit. CQ completions recycle transport buffers. The CS produces the business response after storage processing completes. The SDK checks that response and its CRC before reporting success. [SDK transport traces](sdk.md#trace-the-complete-data-transfer)

If the connection closes while an Append reply is arriving, the SDK drains bytes from completed receives. A complete, verified receipt supplies the business result even when the remaining receive slots are flushed. A truncated receipt or a CRC mismatch returns `OutcomeUnknown`. The SDK does not replay that Append on another connection.

## Start the servers

Each role reads one flat YAML mapping. The option names match the long command-line flags. Quote passwords, paths or hostnames that contain YAML punctuation. Duplicate file keys and additional YAML documents are rejected. The limit is 256 KiB per file.

| Process | Implicit file when present | Explicit file and example override |
| --- | --- | --- |
| RS | `/etc/kytestore/rootserver.yml` | `kytestore_rootserver serve --config rootserver.yml --port=9700` |
| MS | `/etc/kytestore/metaserver.yml` | `kytestore_metaserver serve --config metaserver.yml --rpc-workers=8` |
| CS | `/etc/kytestore/chunkserver.yml` | `kytestore_chunkserver --config chunkserver.yml --port=19000` |

An explicit path must exist. For each option, precedence is command line, its supported environment variable, YAML, then the built-in default. CS also accepts its positional port. RS and MS accept the same file for `schema apply`, `schema check` and `serve`. The package installs sample files under `share/kytestore/examples/`. The `chunkserver.conf` in the node identity directory is managed by CS separately.

RS takes `cluster-id`. MS and CS take `rootserver-endpoints`. RS and MS accept the same backend settings. The default FoundationDB provider requires `metastore-cluster-file`. Select SQL with `metastore-backend` and configure its connection with `metastore-host`, `metastore-port`, `metastore-database`, `metastore-user`, `metastore-password`, `metastore-tls-ca`, `metastore-pool-size`, `metastore-pool-wait-ms` and `metastore-io-timeout-seconds`. Operators can supply credentials via the existing backend environment variables such as `KYTE_PG_PASSWORD`. MS and CS can bind all interfaces and use `advertise-address` to select the IPv4 address they publish to RS. [Database configuration](metastore.md) · [ChunkServer storage](build.md#chunkserver-storage-target)

## Publish RootServer to Consul

External registration is off by default. Set the agent HTTP(S) origin on each RS to enable it. For example, add these options to `rootserver.yml`:

```yaml
listen: "0.0.0.0"
advertise-address: "10.0.0.11"
discovery-consul-url: "http://127.0.0.1:8500"
discovery-service-name: "kytestore-rs-7401"
discovery-refresh-seconds: 30
```

The default service name is `kytestore-rs-<cluster-id>`. When overriding it in a shared Consul catalog, choose a distinct name per cluster. With a wildcard listener, set a reachable IPv4 `advertise-address`. RS publishes the actual bound port, including when the configured port is zero. Its instance ID includes the cluster, advertised IP and port so multiple RS instances can share one name. Use `discovery-token-file` for a Consul ACL token and `discovery-ca-file` for a private HTTPS CA. Consult the agent through its configured origin. The token file is reread on each registry call.

```mermaid
sequenceDiagram
    participant RS as RootServer
    participant DB as Metastore
    participant Agent as Consul agent
    participant App as SDK, MS or CS
    RS->>DB: Verify cluster schema
    DB-->>RS: Ready
    par Independent direct discovery
        App->>RS: Discover through configured seeds
        RS-->>App: Physical cluster ID and service endpoints
    and Background publication
        RS->>Agent: Register service name, instance ID, address and TCP check
        Agent->>RS: Probe the advertised RPC port
    end
```

RS re-registers every 30 seconds by default, including after an agent outage. The existing readiness thread performs the bounded HTTP calls independently of RPC workers. The Consul agent checks TCP every 10 seconds with a two-second timeout. A clean shutdown sends a bounded deregistration while RS still owns its port. If a process dies, Consul marks the failed check critical and schedules removal after it has remained critical for two minutes. Consumers of the registry should request passing instances, for example with `/v1/health/service/kytestore-rs-7401?passing=true`. The SDK, MS and CS can also use explicitly configured RS seeds throughout a registry outage. [Consul agent service API](https://developer.hashicorp.com/consul/api-docs/agent/service) · [Consul health API](https://developer.hashicorp.com/consul/api-docs/health)

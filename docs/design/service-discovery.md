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

Every public SDK startup option is available in YAML. Use the public field name with hyphens in place of underscores. In addition to the fields above, the keys are `request-timeout-ms`, `read-source-timeout-ms`, `read-source-cooldown-ms`, `max-memory-bytes`, `read-timeout-ms`, `write-timeout-ms`, `connections-per-disk` and `max-ec-append-batch-bytes`. Both entry points use the same validation, units and defaults. An explicit missing file returns `NotFound`. Invalid YAML, unknown keys or invalid option values return `InvalidArgument`. [SDK contract](sdk.md)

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

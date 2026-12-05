# KyteStore AdminServer

Open the console in a browser to inspect a KyteStore cluster. The cluster inventory, disk capacity and placement state, queue depths, settings, live metrics and process logs share one HTTP origin. The optional monitoring distribution also includes Prometheus and Grafana OSS for historical charts. Run the console on a trusted management network. It provides anonymous read-only access to process diagnostics and logs.

## Build

From a source checkout, run one of the following commands. The console builds independently of the storage services with Go 1.22 or later. Go verifies the PostgreSQL driver against `go.sum`. The monitoring build also uses curl, tar and sha256sum to fetch and verify pinned upstream Linux x86_64 distributions. The installed package requires no Go toolchain or Docker.

```sh
./build_admin_server.sh
./build_admin_server.sh --with-monitoring
```

The archive and its SHA-256 checksum are in `output/release/adminserver/`. Extract the chosen archive and run the commands below **inside the extracted directory**. The monitoring package can also run in console-only mode. The build accepts `--output DIR` and `--cache DIR`. Upstream archive names and hashes are in `monitoring.lock` in the source directory.

## Deploy

1. Provision a PostgreSQL database for the console. Give its role permission to create a schema and tables. When using Grafana, grant this role permission to create objects in the database's public schema as well. The same PostgreSQL instance can host cluster metadata in a separate database.
2. Enable the process dashboard on the RS, MS and CS instances to inspect, for example with `--dashboard-address=0.0.0.0 --dashboard-port=9810`. Supply a reachable RPC advertise address when binding a wildcard. Give each CS disk process on a shared host its own management port, or choose port 0 for ephemeral ports. RS discovers the actual bound port. Loopback process listeners work for a single-host cluster.
3. Run `./deploy.sh` to enter the RootServer **RPC** addresses, PostgreSQL URI, console bind address and monitoring choice. When monitoring is enabled, also enter the browser-facing console origin for Grafana links, such as `https://admin.example.com`. This starts the selected services in the foreground. The default address is `http://127.0.0.1:9900/`.

For noninteractive deployment, supply flags. A PostgreSQL password can come from a private `.pgpass` file or an environment-provided URI. Use the TLS settings required by your PostgreSQL deployment.

```sh
./deploy.sh --rs 10.0.0.11:9700,10.0.0.12:9700 \
  --pg 'postgres://kyte_admin@pg.internal:5432/kyte_admin?sslmode=verify-full' \
  --listen 0.0.0.0:9900 --public-url http://admin.internal:9900 --monitoring
```

Use `--configure-only` to write a mode-0600 configuration for a service manager. Restart the same deployment with `./bin/kytestore-admin serve --config admin.json --state admin-data`. The process forwards shutdown to its children. The PostgreSQL URI can also be supplied through `KYTE_ADMIN_PG`. The foreground logs report recovery and dependency failures.

## Read the console

| View | What it shows |
| --- | --- |
| Cluster overview | Last complete RS directory, lease coverage, physical usage and the count of disks that supplied a sample. Expired disks remain visible. |
| Process directory | One row per control-service endpoint or CS disk. Select a process for its queue measurements, effective configuration, OpenMetrics text and paginated log tail. A log rotation or process replacement requires refreshing the tail. |
| Metrics history | Opens the four provisioned Grafana dashboards through the console origin. Use their navigation links to keep the time range and shared storage filters. |

| Grafana dashboard | Questions it answers |
| --- | --- |
| KyteStore cluster | How many services are registered, leased and scraped? How much physical space is sampled? What throughput and error rate do reads and appends see? |
| ChunkServer I/O and capacity | How many disks fall in each capacity or utilization band? Which nodes hold the bytes? Which disk is closest to its configured write stop, and which queues have the longest wait? |
| Data health and repair | Which disks returned I/O errors? How often were leases lost per 100 observed disk-hours? Are CRC errors, damaged Chunks or a growing repair backlog visible? |
| MetaServer and RootServer | Is an endpoint saturated in RPC workers, the TCP accept queue, the PostgreSQL connection pool or background work? Which operations are slow or failing? |

Filter storage views by node and disk, or control services by role and RPC endpoint. Ranked disk panels link to the selected process log. Read error percentages use completed RPCs. Lease loss is an availability signal observed through RS. Hardware diagnosis requires device telemetry. Capacity bands count only fresh samples; capacity coverage uses all selected registrations as its denominator.

AdminServer keeps the last complete directory in `kyte_admin.catalog_v1` in its own database. After restart or discovery failure the console labels that view as historical and suspends process forwarding until live discovery succeeds. A package installation binds to one cluster per admin database. Both the database contents and `--state` belong to the deployment. Configure the number of background status collectors (`--workers`, default 8) and refresh interval (`--refresh`, seconds, default 30) at deployment time.

Prometheus scrapes each process directly using the boot-scoped target list at `/api/v1/prometheus/targets` (job `kytestore`). It also scrapes AdminServer's cached RS inventory and disk observations at `/metrics` (job `kytestore-admin`). External Prometheus installations can configure the same two jobs. Prometheus stores time series under `admin-data/prometheus` with seven-day and 5 GB retention limits. Grafana stores its settings in the admin PostgreSQL database. Both monitoring processes bind loopback; the default ports are 19090 and 13000. Use `--prometheus-port` and `--grafana-port` to change them. Set `--public-url` to the browser-facing origin for remote deployment. The console withdraws process scrape targets when discovery fails. A service that has never registered is visible through its own process dashboard until its first successful heartbeat.

The distribution includes upstream license notices. The corresponding monitoring sources are [Prometheus](https://github.com/prometheus/prometheus/tree/v3.5.3) and [Grafana OSS](https://github.com/grafana/grafana/tree/v13.3.2).

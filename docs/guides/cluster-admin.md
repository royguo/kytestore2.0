# Run the cluster console

The console discovers RootServer, MetaServer and each disk's ChunkServer from a list of RootServer **RPC** seeds. Operators use one browser origin to inspect the current topology, disk state, queues, configuration, metrics and log tail. The optional monitoring package adds historical charts at `/grafana/` through that same origin.

```sh
./build_admin_server.sh --with-monitoring
cd output/release/adminserver
tar -xzf kytestore-adminserver-monitoring-v2.0.2-linux-amd64.tar.gz
cd kytestore-adminserver-monitoring-v2.0.2-linux-amd64
./deploy.sh
```

Use a trusted management network. Enable each process dashboard with a reachable management address and port. Provision a dedicated PostgreSQL database for the console and grant its role permission to create schemas and tables. Enter the seeds, database URI and HTTP bind address when prompted. Choose **yes** to enable historical monitoring, then enter the console origin your browser uses for Grafana links. The default console listens on `http://127.0.0.1:9900/`. For unattended deployment, specify the same settings on the command line. Use `--configure-only` to prepare a service manager configuration.

```sh
./deploy.sh --rs 10.0.0.11:9700,10.0.0.12:9700 \
  --pg 'postgres://kyte_admin@pg.internal:5432/kyte_admin?sslmode=verify-full' \
  --listen 0.0.0.0:9900 --public-url http://admin.internal:9900 --monitoring
```

The archive includes a standalone deployment reference in `README.md`.

In this local cluster, the two disk processes share a node ID and advertise distinct RPC endpoints. Select a process to inspect its queues or logs. **Metrics history** opens the Grafana dashboard in the same browser tab.

![Cluster console showing one RootServer, one MetaServer and two healthy disks on one storage node](images/cluster-overview.png)

| Observation | Interpretation |
| --- | --- |
| Live disk with placement paused | RS still has a live lease. The disk reported that it cannot take new groups. Check its free capacity and journal state in the process view. |
| Expired disk | RS retains the durable binding. Its process stops receiving log requests and Prometheus scrapes. |
| Partial capacity coverage | The physical usage total includes only disks that supplied a current sample. Inspect missing disks individually. |
| Saved directory | The console can show its last PostgreSQL snapshot while discovery recovers. Live process reads resume after a complete RS directory walk. |
| Metrics history | The bundled Prometheus scrapes process metrics directly. Grafana uses the provisioned data source, opens as an anonymous Viewer, and stores its settings in the console database. |

```mermaid
sequenceDiagram
    participant Operator
    participant Admin
    participant RS as RootServer
    participant DB as Admin PostgreSQL
    participant P as Process dashboard
    participant Prom as Prometheus
    Admin->>RS: Page RS, MS and disk registrations
    Admin->>DB: Save complete cluster inventory
    Admin->>P: Sample current status with bounded concurrency
    Operator->>Admin: Open a process or refresh its log tail
    Admin->>P: Read selected resource and verify boot identity
    Prom->>Admin: Discover live scrape targets
    Prom->>P: Scrape metrics for the expected process instance
    Operator->>Admin: Open historical charts at /grafana/
```

The inventory uses RS schema version 4 and membership protocol KRS7. Deploy matching RS, MS, CS, SDK and operator tools that speak to RS. An existing version 3 catalog requires a separate migration before using these binaries. For local diagnostics independent of AdminServer, see the [process dashboard guide](process-dashboard.md).

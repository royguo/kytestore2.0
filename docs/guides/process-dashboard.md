# Open a server dashboard

Open `http://HOST:MANAGEMENT_PORT/dashboard` to inspect **one running KyteStore process**. A ChunkServer (CS) owns one disk. A MetaServer (MS) or RootServer (RS) shows its own workers and PostgreSQL connections. The page is available during startup, including while a disk recovers or a service waits for its dependencies.

## Enable and open the dashboard

1. Set `dashboard-port` in the existing YAML configuration for each process you want to inspect. Choose an unused management port on that host. These examples match the sample configurations shipped in `share/kytestore/examples/`.

   | Process | YAML setting | Open on the service host |
   | --- | --- | --- |
   | ChunkServer, first disk | `dashboard-port: 19101` | `http://127.0.0.1:19101/dashboard` |
   | ChunkServer, second disk on the same host | `dashboard-port: 19102` | `http://127.0.0.1:19102/dashboard` |
   | MetaServer | `dashboard-port: 19800` | `http://127.0.0.1:19800/dashboard` |
   | RootServer | `dashboard-port: 19700` | `http://127.0.0.1:19700/dashboard` |

2. Restart that process with its usual configuration. You can also pass the setting as a startup flag, for example `--dashboard-port=19101`. The listener is disabled when the port is omitted. With `dashboard-port: 0`, look up the assigned port in the `dashboard_ready` startup log entry.
3. Open the URL from the table. For a remote process using the default `dashboard-address: 127.0.0.1`, run the following on your workstation, substituting your SSH login and host. Leave the tunnel open and visit `http://127.0.0.1:19101/dashboard` in your browser.

   ```sh
   ssh -N -L 19101:127.0.0.1:19101 operator@storage-host
   ```

The dashboard is read-only and uses a separate HTTP listener from the service RPC port. If you bind it to a management interface, restrict access to operators who may read process settings and logs.

## Read the overview

Check the process identity and **Sampled** time first. The overview refreshes every five seconds and keeps up to ten minutes of queue-depth samples. **Depth** is the value at the latest sample. **Peak** is the highest value the queue has recorded since its tracker started. A dash means the source does not supply that measurement. A CPU value of 1.00 represents one fully occupied core over the sample interval.

### ChunkServer

Match the **Node** and **Disk** IDs to the disk you are investigating. Follow a request through admission, Chunk write ownership, DMA buffers, I/O submission and coroutine resumption. In this capture, **I/O outstanding** has drained to zero after a peak of five, with a limit of 32. The SPDK blobstore has allocated 20 MiB, while live Chunk lengths total 16 MiB. Physical usage and logical data answer different capacity questions.

![ChunkServer overview showing disk identity, capacity and the depth, limit and peak of each I/O queue](images/chunk-overview.png)

Free and usable capacity come from the last storage report. For an SPDK blobstore, their difference gives physical use. The experimental file backend reports capacity for the shared mount and leaves per-process physical use blank. The dashboard reads cached counters. If the disk owner stalls, the **Sampled** time can lag.

### MetaServer

Compare busy RPC workers and the TCP accept backlog with background physical RPCs and the three PostgreSQL pools. A pool's **connections** row counts slots in use. Its **waiters** row counts callers waiting for a slot. In this sample, one caller previously waited for the catalog pool and none are waiting now.

![MetaServer overview showing foreground, physical and catalog PostgreSQL pool occupancy and waiters](images/meta-overview.png)

### RootServer

Check the service state, busy workers, TCP accept backlog and membership store's PostgreSQL pool. In this capture the RS has verified its schema, the accept backlog is zero and all four RPC workers are idle. Use the Metrics tab to check RPC errors and pool timeouts if requests later start failing.

![RootServer overview showing serving state, RPC workers, accept backlog and PostgreSQL pool](images/root-overview.png)

## Inspect settings, metrics and logs

| Tab | How to use it |
| --- | --- |
| **Configuration** | Filter by setting name. Read the effective value, where it came from, and whether it applies at startup or can change at runtime. Credential values are redacted. [Example showing the port setting and its source](images/configuration.png) |
| **Metrics** | Filter by metric name or series label. Select **Refresh** for the latest published snapshot or **OpenMetrics** for the full text at `/metrics`. MS and RS sample counters every five seconds. CS reuses its metrics report, published every 30 seconds by default. Check `kytestore_metrics_snapshot_timestamp_seconds` for freshness and `disk_id` to identify the disk. [Example showing queue depths by disk](images/metrics.png) |
| **Logs** | Open the tab for the latest entries. Select **Earlier entries** to walk backward and **Refresh to latest** to return to the tail. Each page contains up to 100 entries and 64 KiB of log text. |

![ChunkServer Logs tab showing timestamped entries and the Earlier entries and Refresh to latest controls](images/logs.png)

For file-backed history, use one log per process. The dashboard reads the existing regular file selected by `dashboard-log-file`, or detects stderr redirected to a regular file. Under systemd it can read the journal for the current service invocation and PID. If a file rotation or truncation expires the history cursor, select **Refresh to latest**. For a process writing only to a terminal, redirect stderr to a regular file to make history available.

The same management port exposes these read-only endpoints for terminal use.

```sh
base=http://127.0.0.1:19101
curl -fsS "$base/api/status"
curl -fsS "$base/api/config"
curl -fsS "$base/metrics"
curl -fsS "$base/api/logs"
```

For the definitions behind ChunkServer counters, traces and reporting windows, see [ChunkServer observability](../design/observability.md).

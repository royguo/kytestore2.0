# Per-process dashboard

Open `http://HOST:MANAGEMENT_PORT/dashboard` to inspect one running server. Each ChunkServer owns a separate disk and management port. The listener starts during startup, so an operator can see a CS recovering or an MS or RS waiting for dependencies.

| Option | Effective behavior |
| --- | --- |
| `dashboard-port` | Enables the read-only listener. Omit to disable or use `0` to select a free port. The startup log records the selected port in `dashboard_ready`. |
| `dashboard-address` | IPv4 management interface. Defaults to `127.0.0.1`. Use an SSH tunnel or a restricted management network for remote access. |
| `dashboard-log-file` | Optional path to an existing process log. By default the viewer reads redirected stderr when it is a regular file, then tries the current systemd invocation and PID. |

Pass these options in the server YAML or as `--name=value`. For example, set `dashboard-port: 19101` in a disk's configuration, then open `http://127.0.0.1:19101/dashboard`. Use a different port for the next disk. The CS's existing loopback admin listener continues to own runtime configuration changes.

| View | What to look for | Measurement source |
| --- | --- | --- |
| Overview | Readiness, resident memory, CPU in cores, thread count and ten minutes of queue depths | Process-local snapshots every five seconds. CPU is the change in process CPU time divided by elapsed time. Resident memory and OS threads come from Linux procfs. |
| CS queues and capacity | Admission, waiting Chunk writers, tail or DMA contention, submission wait, outstanding I/O, completion waiting for a coroutine, repair and connections | The RTC owner copies existing queue counters. Logical bytes sum live Chunk lengths. Usable and free bytes use the last metrics report's allocation-unit sample. On SPDK, physical use is their difference. The file engine reports the backing mount's usable and free space and omits physical use attributable to an individual process. A peak covers the lifetime of its tracker. Only queues measured by the active backend are shown. A dash denotes an unmeasured value. |
| MS queues | Busy RPC workers, pending TCP accepts, physical RPC packets and foreground, physical and catalog PostgreSQL pool occupancy and waiters | Worker-local counters, the Linux listening socket, the physical executor and existing in-process pool bookkeeping. |
| RS queues | Busy workers, accept backlog and PostgreSQL pool occupancy and waiters | The local control listener and membership store. Readiness means the RS has verified its schema. RPC errors and pool timeouts show subsequent service failures. |
| Configuration | Effective values, source and runtime mutability | The owning configuration loader. Configured port `0` and the actual bound port are shown separately. Passwords and credentials are redacted. A successful CS online update publishes the new value and source. |
| Metrics | Search metric names and series labels, or open `/metrics` for OpenMetrics text | CS reuses its metrics reporter snapshot, every 30 seconds by default. Its collection timestamp is `kytestore_metrics_snapshot_timestamp_seconds`. Every disk series carries its persistent `disk_id`. The identity gauge maps disk to node. MS and RS sample process-local counters every five seconds. Prometheus assigns its scrape target identity to each process. |
| Logs | Latest entries on opening, earlier pages on demand, refresh to return to the newest records | One management worker reads the configured file or the service journal. A page is bounded to 100 entries and 64 KiB. Only one read and up to ten pages per second are admitted. |

The page reads cached snapshots. A scrape or log request does not issue a database query or enumerate Chunks. An isolated CS owner can miss a sample during a stall. Check the displayed sample time. A source scoped to a file should contain only that process's output. File rotation or truncation can expire a cursor. Refresh to continue in the current file. For a process writing to a terminal or pipe outside systemd, redirect stderr to a regular file to retain navigable history.

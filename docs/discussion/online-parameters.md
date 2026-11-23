# Online parameters and management endpoint

The standalone entry point is `kytestore_chunkserver DIRECTORY_OR_DEVICE PORT`;
the file demo also supports `kyte_chunk_demo serve DIRECTORY PORT`.
Both open a second **IPv4 loopback-only** management listener. On either file or SPDK, set
`KYTE_ADMIN_PORT=17001` before startup for a stable management port; the default
`0` selects an available port and logs `admin 127.0.0.1:PORT`. Service and management
ports are startup parameters, cannot change online, and cannot share a bound port.
No externally exposed authenticated production daemon is claimed by this demo.

All backends use one configuration loader and host. `--admin-port=N` overrides
`KYTE_ADMIN_PORT`; duplicate CLI keys and inapplicable backend options are rejected.
See [startup configuration and resource checks](server-configuration.md).
The standalone process accepts `--memory-limit-mib=N` (default 1024, minimum 128)
for its managed live-allocation budget; the complete memory plan must also fit.
It is startup-only and separate from
admission bytes. See [memory accounting and OOM](memory-budget.md).

The endpoint is a small bounded **HTTP/1.1** server. One request per connection,
`Connection: close`; response bodies use `text/plain` key/value fields.
Its implementation is `ChunkServerAdminEndpoint`; `AdminServer` is reserved for
the future independent service. `GET /metrics` is the exception to plain key/value
text: it returns cached OpenMetrics 1.0 with the corresponding Content-Type, or
503 while unavailable/stale. See [metrics and periodic summaries](chunkserver-metrics.md).

```sh
curl --fail http://127.0.0.1:17001/config
curl --fail http://127.0.0.1:17001/stats
curl --fail -X PUT http://127.0.0.1:17001/config \
  --data 'max_qps=200000&sample_window_us=10000000'
```

`GET /config` reads configuration, `GET /stats` reads observed controller state,
and `PUT /config` applies an `application/x-www-form-urlencoded` body. PUT requires
Content-Length; chunked Transfer-Encoding, Expect/100-continue, duplicate headers,
invalid/overflowing lengths, unknown paths and unsupported methods are rejected.
The server does not support HTTP keepalive/pipelining: it processes only the first
request, responds with a self-delimited Content-Length, then closes. Other HTTP
methods and JSON bodies are not supported in this first version. Errors have
non-2xx status (400 invalid config/framing, 413 body too large, 431 header too large).

`GET /config` returns current online settings. `GET /stats` returns effective controller state
(in-flight usage, oldest request age, measured latency, counters), separately from configuration.
RPC counters also distinguish SDK/internal request labels, successful store operations,
business errors, service errors, transport errors and connection rejection. Source
labels are observability only, not authentication or a gate bypass. Store success
can coexist with a later transport failure, so these categories are not disjoint. `PUT /config` constructs a complete
candidate from the current configuration, validates all fields, then publishes
it without yielding on the same Photon owner as admission. A rejected update
changes nothing. Duplicate/unknown keys, nonfinite values, overflow, trailing
numeric garbage and startup-only settings such as `port` or `chunk_size` fail.
The host registers the following online parameters. The same option registry parses CLI values (hyphens) and HTTP values (underscores). Startup output labels parameters as dynamic or static.

| Runtime setting | Scope and application |
|---|---|
| `sample_window_us`, `max_qps`, `max_inflight`, `max_inflight_bytes` | Admission and latency reporting. Startup memory and connection ceilings still apply. |
| `request_timeout_us`, `rejected_drain_timeout_us`, `metrics_sample_every` | New RPC deadlines and subsequent sampling decisions. |
| `metrics_interval_seconds`, `metrics_timeout_ms` | Next collection and subsequent remote-write transfers. |
| `heartbeat_interval_seconds` | RootServer and MetaServer heartbeat interval, default 60 seconds, range 1–86400. A PUT wakes both tasks. The node configuration directory and advertised IPv4 address are startup settings. [Registration and expiry](chunkserver-membership.md) |
| `repair_io_mib_per_second` | Positive process-wide budget, default 128. Waiters recheck a rate change within a 10 ms sleep. |
| `repair_window_pages`, `scrub_pages`, `scrub_interval_us`, `repair_retry_interval_us` | Next repair window, next inspection batch or next retry sweep. Scrub defaults to 8 pages every 10,000 µs. Zero interval pauses new ticks. Retry defaults to 30,000,000 µs. An admitted repair can finish after the timer is paused. |
| `repair_source_attempts` | Attempts with the current source candidates before refreshing topology and selecting an alternative. Range 1–8, default 3 including the initial attempt. Each source round reads the current setting. |
| `chunk_meta_checkpoint_interval_us`, `chunk_meta_checkpoint_batch_records`, `journal_segment_records` | Rearm the periodic timer, use the next dump's batch size, and apply the new segment/backlog threshold. Zero checkpoint interval preserves segment-driven notifications. |
| `idle_poll_us` | Next SPDK idle poll, on the existing owner. |
| `stop_writing_capacity_rate` | New foreground Creates and nonempty Appends use this percentage of the disk's usable physical capacity. Default 90, range 1–100. Lowering it below current usage stops new writes immediately. |

Bind addresses, ports, disk and Chunk geometry, backend, CPU/NUMA placement, startup memory/FD/DMA/connection reservations, metrics identity, transport destination and credentials, and the mock topology source are startup parameters. Changing them requires a restart. The native metrics sender initializes its transport and series identity at startup.

Changing limits affects future admission;
already accepted work is not cancelled. Lowering `max_qps` conservatively pauses
new admission for one second to drain the historical rate budget; clients may
receive BUSY during that transition. Repeated/same settings do not mint credits.
Online `max_inflight` cannot exceed the startup connection limit and
`max_inflight_bytes` cannot exceed its startup value. Values are **volatile**,
reset to the resolved CLI/environment/default configuration after restart;
there is no implicit file write, checkpoint or journal.

The listener uses Photon socket operations and same-owner fibers, not blocking OS
socket reads. Headers are limited to 4096 bytes and form bodies to 1020 bytes; each connection has an absolute
one-second receive/response deadline, by default 4 active handlers
(`--admin-max-connections=1..16`), a listen backlog
of 16, and at most 100 dispatched connections per second (no unbounded burst).
Accept throttling cooperatively sleeps rather than busy-looping accept/close.
Management is not gated by workload admission so an operator can repair a low
limit. Stop closes the listener and drains handlers before configuration owner
is destroyed. There is no allocation or disk IO per workload operation added by
this management listener.

**Security:** there is no authentication or TLS. Loopback is not a user/tenant
boundary: any local process or any process sharing the network namespace may
change settings. Do not expose this endpoint with a public forwarder or shared
host proxy. Remote/multitenant administration needs authentication and transport
security before deployment. Limits mitigate accidental/malicious local load but
cannot make the shared owner immune to CPU starvation or kernel/socket pressure.

Tests: `kytestore_ut --filter chunkserver_admin` exercise actual loopback
requests, atomic multi-key updates, malformed input, one-request handling and HTTP framing,
oversized input, idle timeout, shutdown with pending clients, and restart.

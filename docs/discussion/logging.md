# Process logging

The proprietary C++ code uses `kytestore/log.h`, and is implemented in the `kytestore_util` without any storage dependencies. The code is shared between the Client and Server. Logs from third-party Photon/SPDK are managed by their respective components.

```cpp
LOG(ERROR, "operation failed: %s", result.message.c_str());
LOG_EVERY_N_SECONDS(WARNING, 30, "large IO: bytes=%llu", bytes);
```

Using the printf format, the compiler checks parameter types. Supports INFO/WARNING/ERROR. `kytestore::logging::SetLevel(Level::OFF)` can disable the log output for this instance. The log contains the level, monotonic milliseconds, file and line number, and is written to stderr. Stdout is reserved for service startup information and CSV.

Sparse logs record an atomic timestamp for each invocation point, and a unique printer is selected within the current time window using relaxed CAS. Suppressed invocations do not evaluate format parameters, do not format, do not allocate message memory, and do not acquire stderr locks. Printing uses a 2 KiB stack buffer, oversized messages are truncated, and the previous errno value is retained before the invocation. No additional log threads or unbounded queues are created. However, actual stderr writing may still be blocked, so high-frequency paths should use sparse logs and counters instead of printing for each request.

Large IO has a frequency limit of 30 seconds before the Client sends data and after Server access. It indicates a soft limit of 16 MiB, a hard limit of 64 MiB, as well as the actual number of bytes and Chunk ID. Only data larger than 16 MiB will be processed in the log logic. The Server also accumulates large_io_requests. RPC CRC failures are recorded as rpc_crc_failures, which can be viewed through admin stats.

Test coverage time boundaries, concurrent elections, parameter evaluation during suppression, level closure, and output content.

Reliability diagnosis includes the following structured fields. For more details, see [Fault review](chunkserver-reliability.md):

| Event | Related information |
|---|---|
| `rpc_failed` | Operations, Chunk ID, offset, length, request tag, error code, reason. Limited frequency per second |
| `chunk_fenced` | Chunk ID, observed length, lifecycle chunk_journal_sn, isolation reason. Limited frequency per second |
| `journal_append_failed` / `recovery_transition` | Chunk ID, chunk_journal_sn, status, failure reason or persistence result |
| `chunk_recovery_rollback` | Chunk ID, recovery length, chunk_journal_sn, presence of non-zero exception suffix |
| `spdk_io_failed` | Chunk ID, page number, number of pages, read/write direction, SPDK return value. Limited frequency per second |
| `spdk_completion_pending` | Callback stage, spdk blob ID, page number, pending count. Limited frequency every five seconds |
| `rpc_stalled` | Oldest request age, inflight count/byte, store_fenced. Limited frequency every five seconds |

Sparse logs are used for location and correlation, not for complete operation auditing. The total number of errors and isolation status are supplemented by cumulative metrics. Lifecycle facts are stored in journal/`chunk_meta_checkpoint`. Suspended logs retain the ownership of callback/DMA, and diagnostic timeouts are not considered as the device has been canceled.

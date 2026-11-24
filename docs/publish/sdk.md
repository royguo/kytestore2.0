# SDK interfaces

## Blob interface

Include `<kytestore/sdk.h>` for C++17 or `<kytestore/c/blob.h>` for C. Both use the installed CMake target `KyteStore::sdk_cpp` and `libkytestore_sdk.so.6`. Local initialization, Blob ID conversion, argument validation and completion handling are implemented. Valid operations that need the distributed Blob service currently return `Unsupported`. The following table gives the frozen signatures and their intended service semantics. [C++ interface](../../include/kytestore/blob_sdk.h) · [C ABI](../../include/kytestore/c/blob.h)

| C++ call | Inputs, outputs and completion |
|---|---|
| `sdk.Initialize(options)` | Copies 1–32 comma-separated MetaServer `host:port` endpoints locally. The request timeout covers a whole foreground call, with zero selecting 30,000 ms. Invalid endpoints or a second initialization return `InvalidArgument`. |
| `sdk.CreateBlob(options, id)` | Exclusively creates an empty named Blob with positive capacity in bytes. The default policy is `Replica3`. A name collision returns `AlreadyExists`. Failure clears the output ID. |
| `sdk.LookupBlobId(name, id)` | Resolves the current byte-exact name. Subsequent operations use the ID. Failure clears it. |
| `sdk.OpenBlob(id, mode, handle)` | Opens into an empty output handle. `ReadOnly` acquires a read view. `Append` also acquires exclusive write ownership. |
| `sdk.StatBlob(id, stat)` | Returns capacity, absolute EOF in `used_size_bytes`, `first_valid_offset`, redundancy type and `link_count`. The readable range is `[first_valid_offset, used_size_bytes)`. Failure clears the result. |
| `sdk.HardLinkBlob(id, new_name)`, `RenameBlob(id, old_name, new_name)`, `UnlinkBlob(id, name)` | Add, move or remove one binding. Names share the same ID, contents and writer. Removing the final name retires the object. |
| `sdk.ListBlobNames(id, after_name, limit, page)` | Takes an exclusive cursor (empty for the first page) and 1–256 slots. The page owns its names and `has_more`. Each page reads the current bindings in byte order. On failure the page is empty. |
| `sdk.TruncateBlob(id, new_length)` | Sets the absolute EOF within the current readable range, including both endpoints. A new writer appends from that EOF. |
| `sdk.FTruncateBlob(id, before_offset, first_valid_offset)` | Keeps the Chunk at the absolute offset and its immediate predecessor. Earlier whole Chunks can be released. Returns the actual start, including on a successful no-op. The append cursor stays at EOF. Failure clears the output. |
| `sdk.DeleteBlob(id)` | Deletes an object with one remaining name. Multiple names return `Conflict`. Physical reclamation proceeds in the background. |
| `handle.Append(data, result)`, `AppendAsync(data, result, done)` | Final success identifies the complete call's absolute Blob offset and length. Failure sets `{UINT64_MAX, 0}`. |
| `handle.PRead(offset, buffer, length, bytes_read)`, `PReadAsync(offset, buffer, length, bytes_read, done)` | A read starting before the view's retained start or beyond EOF returns `OutOfRange`. At EOF it returns zero bytes. A failed read delivers zero valid bytes. |
| `handle.Sync(synced_end)` | Requests a durable boundary for the writer's retained prefix. Returns the absolute end on success and zero on failure. The caller may continue appending. |
| `handle.Close()` | Drains accepted I/O and closes the handle. An empty or closed handle may be closed repeatedly. The same ID can be opened later. |

Blob names are 1–255 non-NUL bytes, including any slashes or trailing spaces. A live object has at least one name. Blob IDs have two nonzero 64-bit fields. `FormatBlobId(id, text)` and `ParseBlobId(text, id)` work offline and use exactly 32 lowercase hexadecimal digits, namespace first. For example, `{1, 42}` formats as `0000000000000001000000000000002a`. [Installed C and C++ examples](../../tests/ut/installed_consumer)

Every call returns a primary status and an underlying cause code. An asynchronous submission returning `OK` delivers exactly one final callback, possibly inline. A rejection returns its error immediately and produces zero callbacks. Keep the SDK, handle, buffers, outputs and completion alive through completion. Each concurrent request needs its own outputs. Append and PRead accept up to 64 MiB per call. A failed Append with `OutcomeUnknown` may have written data. Reissuing it can duplicate those bytes. [Status codes](../../include/kytestore/c/status.h)

## Single-node Chunk SDK

Internal tools that access one ChunkServer can explicitly link `KyteStore::client`, include `<kytestore/chunk_sdk.h>` and construct `kytestore::ChunkSdk`. Open a session with a direct endpoint or a logical target and an address resolver. Calls can originate on ordinary application threads. Quiesce callers before closing, moving or destroying the handle. [Buildable example](#build-a-single-node-chunk-sdk-example) · [Chunk Client header](../../include/kytestore/chunk_sdk.h)

## Chunk operations

| Call | Contract |
|---|---|
| `CreateChunk(id)` or `CreateChunk(id, options)` | The caller selects the logical ID. The first form uses the disk defaults. Explicit options supply a positive capacity in user bytes and a preallocation policy. A live Chunk with this ID returns `AlreadyExists` and retains its UID and data. The caller can use `GetChunkInfo` to decide whether to use that replica. Pending reclamation can return `Busy`. |
| `AppendChunk(id, unique_id, expect_offset, data)` | Cache the nonzero local instance UID with the logical ID. The CS checks both that UID and the required EOF in user bytes before writing. An old UID returns `Conflict` even if the two EOFs match. On success `info.assigned_offset` is the start of this call, including when the Client grouped it with other calls. |
| `ReadChunk(id, offset, length, output)` | Delivers the exact requested range or clears the output string on failure. `ReadChunkInto` accepts caller-owned storage. On failure it sets the returned byte count to zero and the caller must discard any partial contents. |
| `GetChunkInfo(id, info)` | Returns local observations including size, readable end, phase, health, damage information and this physical instance's `unique_id`. |
| `SealChunk(id, options)` | The caller supplies `final_size`, a positive `revision`, `seal_time` and the target replica's local `unique_id`. Keep the decision stable across retries. A long replica can seal the chosen prefix. A short one records the required suffix and returns `SealNeedsRepair`. |
| `TrimChunk(id, unique_id, offset, length)` and `DeleteChunk(id, unique_id)` | Trim discards complete interior data pages of a sealed Chunk. Delete retires the local instance. Both operations require its nonzero UID. A healthy replacement with the same logical ID returns `Conflict` when addressed with the old UID. |

Public reads resolve a logical Chunk ID on the bound disk. After physical replacement or deletion and recreation, a subsequent read can return the new instance's verified bytes. A preceding GetChunkInfo does not pin an instance. Internal repair clients can pin a healthy Sealed revision for multiple range reads. [Public read API](../../include/kytestore/c/client.h) · [Replica read views](replica-repair.md)

The C++ create options expose capacity and preallocation. The C function `kytestore_chunk_create_with_profile` also accepts the replica type and EC shard index. After `AlreadyExists`, callers that need to verify an EC assignment must use the internal replica descriptor. Public GetChunkInfo omits those two fields. [Create options](../../include/kytestore/chunk_options.h) · [Replica descriptor API](../../include/kytestore/client/chunkserver_client.h)

SDK and internal clients send the same Seal decision. A verified reply sets `info.server_replied` even for Busy, NotFound or an instance conflict. `info.observed_eof` is `UINT64_MAX` until the server identifies the intended instance and observes its length. A lost reply leaves the flag clear. A retry sends the original decision including its UID. [Seal receipt and C interface](../../include/kytestore/c/client.h)

The single-node C and C++ SDKs accept Trim offsets and lengths in user bytes. They read the instance UID, state and sealed EOF with GetInfo, then round inward to complete 4,082-byte payload pages and exclude the last data page even when full. For a sufficiently long Chunk, `offset=1, length=8164` discards exactly `[4082, 8164)`. An in-bounds request covering no eligible page succeeds after validation. An original range past EOF returns `OutOfRange`, and unrepresentable offsets or lengths return their overflow codes. The raw ChunkServer RPC accepts only nonempty aligned interior ranges. [Range calculation](../../include/kytestore/protocol/chunk_pages.h) · [Client](../../src/client/client_core.cc)

A successful physical Trim applies to the selected local replica. The mutation checks the UID again on the server. An unconfirmed discard or durability barrier returns `OutcomeUnknown` with the underlying cause. A replica that missed Trim can still serve its original CRC-valid bytes. On a replica that completed Trim, a read touching a discarded page returns `CrcFailed`. The Chunk SDK calls the selected server directly. [SPDK discard](../../src/chunkserver/spdk_chunk.cc) · [Status definitions](../../include/kytestore/c/status.h)

Append and Read warn above 16 MiB and reject requests above 64 MiB. Configured queue and byte budgets can reject smaller requests. Ordinary Append acknowledges local direct I/O completion. Seal flushes data and footer before publishing the sealed state. [I/O limits](../../include/kytestore/c/io_limits.h) · [Operations and receipts](../../include/kytestore/c/client.h)

Get the UID once with `GetChunkInfo` when opening a local replica. Cache it with the target disk and logical ID for Append, Seal, Trim and Delete. Whole-replica replacement and explicit recreation generate fresh UIDs.

When Read returns `CrcFailed` on an Unsealed replica, GetChunkInfo reports BrokenReadOnly and the affected page range. Other verified pages remain readable. The caller chooses the final length across replicas and sends the UID-bound Seal decision. A confirmed `SealNeedsRepair` means the ChunkServer retained that decision for repair. [Sealing after a failed read](replica-repair.md#from-a-failed-read-to-a-sealed-repair)

Delete succeeds once `logical_deleted` is durable and visible. While physical cleanup is pending, GetChunkInfo reports LogicalDeleted, reads return ChunkDeleted, and another Delete with the same UID succeeds. After the maintainer frees the storage and commits `physical_deleted`, GetChunkInfo, Read and a fresh Delete return NotFound. The same logical ID can then be created again. [Local deletion and reclamation](../../src/chunkserver/local_chunk.cc)

For Create and logical Delete, a failure before the journal write returns the local error. If the record could have reached storage and its flush is unconfirmed, the CS returns OutcomeUnknown with the underlying cause. If the log is durable but the CS cannot publish Create or logical deletion in memory, it returns JournalUnavailable with the committed operation identified in the message and fences the directory until replay. [Journal writes](../../src/chunkserver/chunk_journal.cc) · [Directory publication](../../src/chunkserver/local_chunk.cc)

## Append results

- A server reply of `NoSpace` reporting the disk write watermark means the Append was rejected before writing. Its local UID and EOF remain available in the receipt. Retry at the same confirmed offset after space is reclaimed or the operator raises the watermark. [Disk write admission](chunk-layout.md#deletion-and-disk-space)
- A `Conflict` with `info.server_replied` set and a nonzero `info.unique_id` different from the UID sent means the server rejected a stale instance before writing. The receipt identifies the responding node, disk, current UID and observed EOF. The caller refreshes its cached replica mapping, using GetChunkInfo for a directly selected disk. If the refreshed placement and confirmed offset still authorize these bytes, the caller can issue a new Append with that UID and offset. ChunkSdk returns the conflict to the caller.
- A verified `OffsetMismatch` means this call did not write. If `info.server_replied` is set, inspect `observed_eof`, `node_id`, `disk_id` and `unique_id`. The caller can request read-only status with `MarkChunkReadOnly(receipt)`. The CS checks that the instance and observed EOF still match.
- An `OutcomeUnknown` can include a device submission or a lost reply. Retain the attempted offset and bytes while reconciling the result. A matching EOF alone cannot establish which bytes were written.
- `ChunkAppendTask(id, unique_id, starting_offset)` holds an immutable instance UID and an in-process cursor for one writer. `Write()` advances on success. An offset mismatch, conflict or unknown outcome sets `NeedsDecision()`. Use `ResumeAt(confirmed_offset)` to resume on the same instance. Create a new task when the caller selects a replacement UID. [SDK implementation](../../include/kytestore/chunk_sdk.h)

The `node_id` and `disk_id` in an Append receipt identify the disk that answered. Each physical Chunk instance has its own `unique_id`. The server checks the disk at connection setup and the Chunk's local UID and expected EOF on each Append. [Wire fields](../../include/kytestore/protocol/chunk_rpc.h)

## Target binding and reconnection

| Open options | Connection behavior |
|---|---|
| `target = {node_id, disk_id}`, `resolve_target` and optional `resolve_context` | The owner of the placement decision supplies the identity and the lookup callback. Set `port = 0` to look up the endpoint before the first dial, or supply a cached host and port. Every new TCP connection sends the expected pair in its first RPC. A different disk returns `Conflict` before processing any Chunk operation. The Client immediately looks up the intended pair again. |
| `target` and a fixed host and port | Connections verify the configured pair each time. Finding a new address requires a resolver. |
| Host and port only | The first connection discovers the receiver's identity and confirms it. All further connections on that handle verify the same pair. Use an explicit target when the caller already knows which disk should receive the operation. |

`target_refresh_failures` defaults to 3. Set it to 1–16 to tune the consecutive-failure threshold shared by all connections on the handle. Transport failures, `Unavailable`, `IoTimeout` and `IoError` count, including an IO error or timeout reported as the cause of an uncertain Append. An ordinary server reply, including `OffsetMismatch`, `NotFound` or `Busy`, resets the streak. A local deadline leaves the counter unchanged. At the threshold the Client invalidates the cached address, coalesces concurrent lookups, and binds a fresh connection. A dial to a cached address reserves part of the deadline for a lookup and another dial. Each lookup receives the remaining time and must yield the Client IO owner while waiting. The application must keep the resolver context alive through close. C callers can use `kytestore_client_open_target`. [C interface](../../include/kytestore/c/client.h) · [Client options](../../include/kytestore/chunk_options.h)

Reconnection restores service for later calls. The Client can retry a request once when the transport confirms that zero bytes were sent and time remains. After a Delete returns OutcomeUnknown, the Client can make up to two further attempts within the original deadline, on the same logical node, disk and UID. An acknowledged Delete or confirmed absence completes that pending deletion. A confirmed UID conflict is returned to the caller. If the attempts still cannot establish the outcome, the Client returns the original OutcomeUnknown. A fresh Delete that finds no replica returns NotFound. Create leaves AlreadyExists and unknown outcomes to the caller. If the connection fails after an Append could have reached the peer, the caller receives `OutcomeUnknown` and reconciles the attempted range before issuing another Append. [Client dispatch](../../src/client/client_core.cc)

## Slow RPC traces

Wire v15 uses an 80-byte header. The last two big-endian words carry the trace ID and trace policy. The policy uses bit 63 for `force_log` and bits 0–62 for `max_timeout_ms`, saturating larger thresholds. The request and response CRCs cover both words. A zero ID disables tracing. With a positive ID, a zero threshold correlates ordinary logs and a positive threshold emits one `rpc_slow` warning if server time exceeds it. Setting `force_log=1` emits one `rpc_trace` stage summary for the chosen RPC even when it finishes within the threshold. The request deadline controls cancellation.

In C++, create a `kytestore::RpcTraceScope` around synchronous calls on the same application thread.

```cpp
std::string data;
{
  kytestore_trace_options_t options{};
  options.trace_id = 78142;
  options.force_log = 1;
  kytestore::RpcTraceScope trace(options);
  auto status = chunks.ReadChunk(id, 0, 4096, data);
  if (!status.ok()) return report(status);
}
```

In C, save and restore the previous settings, including on error paths.

```c
kytestore_trace_options_t previous =
    kytestore_client_exchange_trace((kytestore_trace_options_t){.trace_id=78142, .force_log=1});
kytestore_status_t status =
    kytestore_chunk_read_into(client, chunk_id, offset, buffer, length, &bytes_read, &error);
kytestore_client_exchange_trace(previous);
```

The Client copies the settings into each queued request. Adjacent Appends can share a wire RPC when they address contiguous offsets on the same Chunk instance and have identical trace settings, including `force_log`. Retries and internal donor reads propagate the same settings. A trace ID can therefore identify several log lines across disks. Use the disk, operation, Chunk and connection-local request tag to distinguish individual RPCs.

| Log fields | Meaning |
|---|---|
| `node_id`, `disk_id`, `unique_id` | The logging component's known identities. Startup uses `-` until it loads the node and disk. A disk-wide event or an unresolved Chunk uses UID `0`. |
| `trace_id`, `source`, `operation`, `chunk`, `tag`, `offset`, `length`, `code` | Caller correlation, SDK or internal origin, and request and outcome fields. Offset and length are the operation's wire arguments. |
| `total_us`, `max_timeout_ms`, `phase` | Wall time on the server's monotonic clock beginning with the first header bytes. The server checks before handing response bytes to TCP, including after a writable wait. A slow request that loses its connection can report `aborted` or `send_failed`. |
| Per-stage `*_us` fields | Time in header receipt, validation, admission, body receipt and CRC, writer wait, dispatch, page and tail work, DMA acquisition, IO queue, backend submission through callback, coroutine resumption, response CRC and send. Lifecycle and repair RPCs also report the stages they visit, including storage metadata, journal wait and IO, donor access and repair bandwidth. |
| `backend_submissions`, `backend_first_submit_mono_ns`, `backend_last_callback_mono_ns`, `backend_callback_tid` | For traced SPDK data IO, the number of blob submissions, the earliest submit and latest callback on the local monotonic clock, and the Linux TID of the last callback. The interval covers wall time across submissions. `backend_io_us` sums their individual durations, which can overlap. |

Stage times include nested work. For example, a body receive can also compute a CRC, and repair dispatch includes donor access. `start_mono_us` is the server's monotonic timestamp upon receiving the first request-header bytes. `total_us` measures elapsed time from that point through the instant the server prepares the trace line. Timestamps from processes on the same host and monotonic clock can be correlated. For other hosts compare durations. The server can still have response bytes left to send. Socket idle time before the first header byte, the SDK caller queue and network delivery after the final kernel send are outside this server measurement. Both forced and threshold-based tracing work with `metrics-sample-every=0`. [Wire layout](../../include/kytestore/protocol/chunk_rpc.h) · [Trace implementation](../../src/transport/photon_chunk_server.cc)

## Build a single-node Chunk SDK example

From the repository root, install the Client package from a Photon-enabled build. The SDK exposes C++17 headers and the shared Client library. [Build and installation](build.md)

```sh
export KYTESTORE_PREFIX="$PWD/sdk-install"
cmake --build build-client --target kytestore_client kytestore_sdk_cpp
cmake --install build-client --prefix "$KYTESTORE_PREFIX"
```

In your application's `CMakeLists.txt`, link the installed target. C applications can link `KyteStore::client` and include `<kytestore/c/client.h>`.

```cmake
cmake_minimum_required(VERSION 3.20)
project(chunk_example LANGUAGES CXX)
find_package(KyteStoreClient 7 CONFIG REQUIRED)
add_executable(chunk_example example.cc)
target_link_libraries(chunk_example PRIVATE KyteStore::client)
```

Save the following as `example.cc`. It creates Chunk 42 on one disk, appends five bytes at offset zero, seals the confirmed prefix and reads it back.

```cpp
#include <kytestore/chunk_sdk.h>
#include <cstdint>
#include <iostream>
#include <string>
#include <string_view>

int report(const kytestore::Status& status) {
  std::cerr << "SDK error " << status.code << ": " << status.message << '\n';
  return 1;
}

int main() {
  kytestore::ChunkSdk chunks;
  kytestore::ChunkSdkOptions connection;
  connection.host = "127.0.0.1";
  connection.port = 19000;
  if (auto status = chunks.Open(connection); !status.ok()) return report(status);

  constexpr std::uint64_t id = 42;
  constexpr std::string_view payload = "hello";
  kytestore::ChunkCreateOptions create;
  create.capacity = 128ULL << 20;
  create.preallocate = false;
  if (auto status = chunks.CreateChunk(id, create); !status.ok()) return report(status);

  kytestore::ChunkInfo replica;
  if (auto status = chunks.GetChunkInfo(id, replica); !status.ok()) return report(status);
  auto append = chunks.AppendChunk(id, replica.unique_id, 0, payload);
  if (!append.ok()) return report(append);

  kytestore::ChunkSealOptions seal;
  seal.final_size = append.info.assigned_offset + payload.size();
  seal.revision = 1;
  seal.seal_time = 1;  // Example timestamp chosen once for this seal decision.
  seal.unique_id = append.info.unique_id;
  if (auto status = chunks.SealChunk(id, seal); !status.ok()) return report(status);

  std::string data;
  if (auto status = chunks.ReadChunk(id, 0, payload.size(), data); !status.ok()) return report(status);
  std::cout << data << '\n';
  return data == payload ? 0 : 1;
}
```

In a second terminal, start the SPDK-enabled server with a fresh AIO image. Set `TMPDIR` to a writable directory on a filesystem that supports direct I/O. The example initializes the image on its first start. Omit `--format-spdk` on subsequent starts.

```sh
demo=$(mktemp -d "${TMPDIR:-/tmp}/kyte-demo.XXXXXX")
mkdir "$demo/data"
fallocate -l 256M "$demo/data/device.img"
./build-spdk/kytestore_chunkserver 19000 --disk-data-dir="$demo/data" --disk-meta-dir="$demo/meta" \
  --node-config-dir="$demo/node" --format-spdk --admin-port=0
```

In the terminal where you exported `KYTESTORE_PREFIX`, change to the application directory and run the example. It prints `hello`. Running it again against the same disk returns `KYTESTORE_ALREADY_EXISTS` at Create.

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/chunk_example
```

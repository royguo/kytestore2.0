# ChunkServer operations toolkit

The release bundle installs the disk operator executable in `tools/chunk_tools`. A running ChunkServer owns its disk. Use its HTTP endpoint for process statistics and its Chunk RPC endpoint for inspection and repair. Use the two disk directories for offline metadata inspection. Both an original disk and a copy taken at a common, stopped point are supported. [Build the bundle](build.md#relocatable-linux-bundle)

| Command | Input | Result |
|---|---|---|
| `status` | `--admin HOST:PORT` | Live admission and memory statistics, plus sampled disk space, queue depths, journal, checkpoint and repair counters. The metrics snapshot timestamp identifies the sample. |
| `chunk info` | `--rpc IPV4:PORT --chunk ID` | Bound node/disk ID, local UID, phase, health, observed and readable EOF, seal decision, recovery flags and damaged page ranges. A frozen instance also reports its writer epoch and freeze operation ID. An undecided seal size is JSON `null`. |
| `chunk verify` | Same as info, optional `--offset BYTES --length BYTES` | Reads the range through the CS with a bounded buffer. Reports view type, verified prefix and the first failed batch. A full check of a known broken replica reports damage even if its accessible bytes pass. |
| `chunk repair` | Same RPC and ID, mandatory `--node-id NODE --disk-id DISK --kind KIND` | Runs the existing CS repair operation once. A successful receipt contains the resulting UID, verified bytes and publication flag. |
| `meta check` | `--disk-data-dir DIR --disk-meta-dir DIR` | Checks image/metadata identity, active journal, anchored checkpoint generations and their journal replay in memory. Reports each path independently and returns nonzero when a required path is damaged. Generation zero denotes replay from the beginning. |
| `journal inspect` | Same directories, optional `--from-sn N --limit N` | Lists retained records in ascending sequence order. The default page shows up to 32 recent records. The inclusive start and `next_sn` allow pagination. The maximum page size is 1,024. |

## Inspect a live replica

The admin endpoint binds to loopback. Run the command on the server or forward its admin port. The RPC endpoint accepts an explicit IPv4 address. Supply node and disk IDs to bind a query to a specific target. The returned IDs identify the server that actually replied. An optional numeric `--trace-id` correlates the request with server observations.

```sh
tools/chunk_tools status --admin 127.0.0.1:19001
tools/chunk_tools chunk info --rpc 127.0.0.1:19000 --chunk 42 --json
tools/chunk_tools chunk verify --rpc 127.0.0.1:19000 --chunk 42 --offset 0 --length 4096
```

Verification pins a healthy Sealed source for the lifetime of its replica view. Ordinary reads of a Writable or BrokenReadOnly replica observe the readable range and recheck its identity. Concurrent appends can advance EOF. A failed batch gives an upper bound on the suspect range. GetInfo provides the page ranges the CS has actually marked. Verification uses the server's existing read and damage-reporting semantics. A successful explicit range check applies to that interval. A whole-Chunk verdict also considers the recorded local health. Authoritative seal, topology and trim decisions remain the responsibility of MetaServer.

## Request a repair

```sh
tools/chunk_tools chunk repair --rpc 127.0.0.1:19000 --node-id "$NODE_ID" --disk-id "$DISK_ID" \
  --chunk 42 --kind pages --first-page 12 --page-count 2 --json
```

Page numbers are zero-based data pages, excluding the header and footer. Other kinds are `missing-tail`, `whole` and `install`. Use `install` for a missing replica on the destination. The destination CS determines admissibility and uses its configured topology client to obtain the seal decision, donor set and discard ranges. A standalone integration deployment can use `--mock-repair-topology`. Missing authority and donor failures propagate to the caller. After an unknown result, query the destination before deciding to retry. [Repair and publication semantics](replica-repair.md)

## Examine a stopped disk

```sh
tools/chunk_tools meta check --disk-data-dir "$DATA_DIR" --disk-meta-dir "$META_DIR" --json
tools/chunk_tools journal inspect --disk-data-dir "$DATA_DIR" --disk-meta-dir "$META_DIR" --from-sn 1 --limit 20
```

Both commands acquire shared, nonblocking leases on the existing metadata lock and the SPDK AIO image. An active owner returns `busy`. They read the SPDK superblock and identity blob metadata directly, then check the metadata with the ChunkServer decoders. Inspection opens existing inputs read-only. The image size has no effect on the number of identity pages read. Metadata replay uses the process's inspection budget, configurable with `--metadata-memory-mib`. This budget applies to the in-memory metadata table. Supply a larger budget for disks configured above the default. A metadata check covers recoverable lifecycle records and checkpoint contents. Use online verification for user data pages.

All commands accept `--json`. Standard output contains the report and standard error carries diagnostic logs. Exit codes are 0 for success, 2 for command syntax, 3 for detected corruption or a broken replica, 4 for an inconclusive operation such as a busy disk, mismatched identity or an unknown repair outcome, and 1 for other operational failures. Inspect `code` and the optional `cause` and `message` for the underlying result.

# Operator tools

| Command | Scope | Interface |
|---|---|---|
| `blob_tool` | Manage names and inspect published Blob data | Installed public C++ Blob SDK |
| `chunk_tools` | Inspect a disk, verify a physical Chunk, request repair, inspect an offline journal | CS RPC, admin endpoint and disk metadata |
| `admin_tool` | Discover the running cluster, inspect disk placement and MS metrics, tail a local service log | RootServer directory and MS metrics RPC |
| `fio_tool` | Run fio sequential Append, sequential PRead and random PRead workloads | External fio engine using the installed public C Blob API |

## Build

Run `./build.sh` to build and package the SDK, tools, services and their runtime dependencies. The default package has a `bin/` directory and a `lib/` directory. For an existing configured build, use the targets below. The fio target on Linux builds the pinned fio 3.33 runner and the matching engine. The archive hash is verified at build time. For offline builds, pass `-DKYTE_FIO_SOURCE_DIR=/path/to/configured/fio-3.33` with its compiled `fio` and `config-host.h`. `-DKYTE_BUILD_FIO_TOOL=OFF` omits the fio pair. [Build prerequisites](../docs/design/build.md) · [fio external engine interface](https://github.com/axboe/fio/blob/fio-3.33/engines/skeleton_external.c)

```sh
cmake --build "$BUILD" --target blob_tool admin_tool chunk_tools fio_tool_runner
export PATH="$BUILD:$PATH"
export KYTE_ROOTSERVER_ENDPOINTS=127.0.0.1:17000
```

## Blob administration

Create and inspect a Blob by stable ID. Names are byte strings. Listing matches literal prefixes, including `%` and `_`, and prints one row per live name binding. Hard links share an ID. Use the last original name as the exclusive `--after` cursor. Each page reads a snapshot, so concurrent renames can affect later pages. Names in the CLI output use percent-escaping for bytes outside printable non-space ASCII and for `%`. Each SDK page holds at most 256 entries.

```sh
id=$(blob_tool create --name bench/run --capacity 1073741824 --copies 3)
blob_tool lookup --name bench/run
blob_tool list --prefix bench/ --limit 64
blob_tool list --prefix bench/ --after bench/run --limit 64
blob_tool stat --id "$id"
blob_tool check --id "$id"
blob_tool link --id "$id" --name bench/alias
blob_tool rename --id "$id" --name bench/alias --new-name bench/archive
blob_tool rename --id "$id" --name bench/archive --new-name bench/current --mode replace-existing
blob_tool unlink --id "$id" --name bench/archive
```

`check` reads from the first retained byte to the published EOF captured at the start, using a 1 MiB buffer. A short read or SDK error fails the check and reports the offset. A successful check establishes logical readability through the SDK, which may use another replica or EC reconstruction. Use physical Chunk verification for per-copy evidence. An empty Blob reports zero readable bytes. For explicit removal use `blob_tool delete --id "$id"` with the final name still present. [Blob API semantics](../docs/design/sdk.md)

## Cluster administration

```sh
admin_tool topology
admin_tool disks --limit 64
admin_tool metrics --endpoint 127.0.0.1:18000
admin_tool logs --file /var/log/kytestore/metaserver.log --bytes 65536
chunk_tools --help
chunk_tools status --admin 127.0.0.1:19000
```

Topology streams all live disk pages. It distinguishes configured RS seeds from discovered MS and CS addresses. Each disk carries its node, lease, session and placement eligibility. A full disk page supplies an exclusive continuation cursor. Metrics targets must be registered MS endpoints. Logs read up to 1 MiB from an explicitly named local file. Cluster-wide log aggregation, rack inventory and operator-driven drain or removal require additional service APIs. [Chunk tool commands and exit codes](../docs/design/chunk-tools.md)

## fio workloads

Pre-create a dedicated Blob with the required layout and capacity. fio uses the selected job's `filename` as a Blob name. Supply a byte size and one Blob per job. The SDK opens one handle per job and holds fio buffers through async completion. Set `iodepth` for concurrent requests. Use distinct Blobs for concurrent writers. Writes must begin at the published EOF and proceed sequentially. A write to an occupied range, a random write, a mixed read/write job or fio unlink fails. Use a separate read or verification job after the writer closes. A failed or ambiguous Append fails the fio request and is never replayed by the engine.

```sh
fio_tool --name=fill --filename=bench/run --rw=write --size=64m --bs=64k --iodepth=8 \
  --verify=crc32c --do_verify=0 --verify_state_save=0
fio_tool --name=check --filename=bench/run --rw=randread --size=64m --bs=64k --iodepth=16 \
  --verify=crc32c --verify_state_load=0 --output-format=json
```

The launcher selects the packaged SDK plugin. Leave the fio job's `ioengine` unset. The reported latency includes the SDK and cluster path. Hardware queue depth and physical bytes can differ with replication, EC or SDK batching. Run the operator regression against native PostgreSQL and real RS, MS and SPDK AIO CS processes with `python3 tests/ut/with_postgres.py "$BUILD/kytestore_ut" --case operator_tools`. [fio job options](https://fio.readthedocs.io/en/latest/fio_doc.html)

### Disk admission

Use the remote `admin_tool disk-policy` command with a stable disk ID and its expected IP or node ID. It queries the same cluster-scoped policy on any RS. The RS operator configures the credential file on each RS process. [Modes, deployment and recovery](../docs/design/disk-placement.md)

```sh
admin_tool disk-policy --rs "$RS" --ip "$IP" --disk "$DISK" --token-file "$TOKEN"
admin_tool disk-policy --rs "$RS" --ip "$IP" --disk "$DISK" --token-file "$TOKEN" --mode no-allocate
admin_tool disk-policy --rs "$RS" --node "$NODE" --disk "$DISK" --token-file "$TOKEN" --mode offline
admin_tool disk-policy --rs "$RS" --ip "$IP" --disk "$DISK" --token-file "$TOKEN" --mode active
```

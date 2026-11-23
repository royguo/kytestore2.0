# Chunk operations toolkit and release bundle

This proposal covers one ChunkServer disk. The operator entry point would be one executable, `chunk_tools`, with subcommands. An operator could run the same bundle on the disk host, on a recovery host, or against a running server. The public Blob SDK would have no dependency on it.

The first release ships the bundle, status, online Chunk info/verification/repair, and offline metadata and journal inspection. The published guide gives current flags and exit codes. Staged metadata rebuild, disk backup/restore and migration remain later milestones. [Current toolkit](../publish/chunk-tools.md)

## Access paths

| Input | How it works | Consistency and ownership |
|---|---|---|
| Running server, local or remote | `--rpc HOST:PORT` uses ChunkServerClient or InternalChunkClient. `--admin HOST:PORT` reads the existing HTTP config, stats and metrics. | The CS owns its disk and performs all live IO. Mutations bind the intended node and disk. GetInfo on a Writable Chunk is an observation at the time of the call. A pinned healthy Sealed source supports a reproducible content read. |
| Stopped disk | `--disk-data-dir DIR --disk-meta-dir DIR` identifies the SPDK AIO image and its matching metadata. | Reuse the CS disk and image leases and verify the identities before inspection. A running owner returns Busy. An inspector must open existing inputs without creating files, formatting, truncating a journal tail, or starting recovery. |
| Forensic or backup copy | The same directory inputs point at an offline copy captured at a common cut. | Open immutable files read-only. SPDK blobstore loading must first be shown to leave the image byte-identical. If the loader needs writes, use a disposable writable clone for data checks and label the result accordingly. Metadata-only checks can run directly on the immutable files. |

Today the HTTP listener binds to loopback. For remote administration use a forwarded admin port or run the tool on the host. The data RPC uses its configured listen address and target-binding handshake. Remote access never requires sharing the server's filesystem. The admin endpoint returns aggregates; it cannot enumerate per-Chunk damage. [HTTP implementation](../../src/service/chunkserver_admin.cc) · [Internal client](../../include/kyte/internal_chunk_client.h)

## Proposed commands

Options below illustrate the proposed CLI. A human-readable table would be the default. `--json` would supply a stable status, observation and units for scripts. Range inputs would explicitly use logical bytes (`--offset`, `--length`) or zero-based data pages (`--first-page`, `--page-count`). The layout codec supplies the payload width and physical mapping.

| Command | Behavior and implementation |
|---|---|
| `status`, `chunk info` | Show disk pressure, pending queues, checkpoint progress and repair counters, or return one Chunk's disposition, local UID, observed and readable EOF, seal decision, damage reasons and recorded ranges. Reuse HTTP and GetInfo. Unknown disk identity in an HTTP response must not be treated as a verified mutation target. |
| `chunk verify` | Online, open a pinned healthy Sealed donor and verify a bounded stream of logical reads. On BrokenReadOnly, use ordinary range reads and report what was readable, any CRC failures and the observed instance. On BrokenNotAvailable, return the stored damage and the read refusal. A stopped disk or detached copy supports deeper inspection of the physical header, page CRC and sequence, footer and metadata references. Online reads through the CS retain its damage-reporting behavior. A Writable probe or any unpinned read can only report what it observed. |
| `meta check`, `journal inspect` | Offline. Validate disk identity, checkpoint head and its referenced generations, checkpoint disk ID and CRC, and journal segment linkage and record sequence through the recoverable end. Report replayable and ambiguous ranges, an incomplete tail, and extracted lifecycle events. Reuse the existing formats and read-only readers. |
| `meta rebuild --out DIR` | Offline. First produce a plan showing which anchored checkpoint, journal range and disk ID would be used. Materialize a complete candidate metadata directory at a new path, including identity and sequence watermarks. Reopen the candidate and compare its reconstructed state on a disposable data copy. Stop at the first uncertain lifecycle decision. A matching blob alone cannot resurrect a deleted Chunk. The original pair remains available for rollback. |
| `chunk repair` | Online. Dispatch existing repair kinds `pages`, `missing-tail`, `whole`, or `install` through InternalChunkClient. The CS owns range checks, source selection, EC reconstruction, bandwidth budgeting, verification, journal publication and reclaim. Show the original code, target, resulting local UID, verified bytes and publication result. After a lost reply, re-read the target state before deciding whether to retry. An operator's plan that promises an exact instance must be revalidated by the owner at execution. |
| `backup meta`, `backup disk`, `backup verify`, `restore disk` | First support a stopped disk or an externally guaranteed common snapshot. A metadata backup preserves the checkpoint, required journal chain and identity for diagnosis. A full backup also includes the matching image. Record the scope, versions, identities, sizes and digests. Restore into empty staging directories and reopen in isolation before moving the paths into service. A copy preserves the original disk identity and must not simultaneously join the cluster. |
| `chunk export`, `replica copy` | Export one healthy Sealed Chunk through a pinned, bounded source view with a manifest and content digest. A recoverable export needs the authoritative seal decision and discard list. For copying to another disk, let the destination run InstallReplica and obtain its own local UID. Verify the target and leave the source in service. Cluster migration also needs a topology switch and source retirement authorized by MetaServer. |

An all-zero page does not establish an authoritative trim decision. The offline inspector should report the observation and its uncertainty. Restoring a sealed replica or selecting a repair uses the seal revision, topology and full discard list from the same MetaServer decision. The standalone server currently accepts a mock topology provider. With no authority configured, a tool can inspect the fault and report the missing prerequisite. It cannot infer EC source membership, deleted state, or discard ranges from bytes on disk. [Repair contract](../publish/replica-repair.md) · [Metadata readers](../../include/kyte/photon_chunk_meta_checkpoint.h) · [Journal reader](../../include/kyte/chunk_journal_reader.h)

### Incident examples

```sh
# Triage a live disk, then locate the affected replica.
chunk_tools status --admin 127.0.0.1:19001
chunk_tools chunk info --rpc 127.0.0.1:19000 --chunk 42 --json
chunk_tools chunk verify --rpc 127.0.0.1:19000 --chunk 42

# Ask the target owner to repair an already identified sealed page range.
chunk_tools chunk repair --rpc 127.0.0.1:19000 --node-id "$NODE" --disk-id "$DISK" \
  --chunk 42 --kind pages --first-page 19 --page-count 2

# Inspect and back up a stopped disk before preparing replacement metadata.
chunk_tools meta check --disk-data-dir "$DATA" --disk-meta-dir "$META"
chunk_tools backup disk --disk-data-dir "$DATA" --disk-meta-dir "$META" --out "$BACKUP"
chunk_tools backup verify --input "$BACKUP"
chunk_tools meta rebuild --disk-data-dir "$DATA" --disk-meta-dir "$META" --dry-run
chunk_tools meta rebuild --disk-data-dir "$DATA" --disk-meta-dir "$META" --out "$CANDIDATE"
```

For fleet scans, start with offline enumeration. If online enumeration is needed, add a bounded, paginated CS operation with a resume cursor and weak-consistency semantics. A client that knows a Chunk ID can already use GetInfo. A live full-disk backup spanning independent files would require an explicit snapshot or pin contract before advertising a consistent restore point.

For a move within a node, an exclusive stopped-disk restore retains the original node/disk pairing. For a move to another node, the destination uses its own disk identity and installs a new local replica. Rewriting `disk.conf` to attach a disk to another node would defeat the pairing check. Expose the evidence behind each verdict: verified ranges, damage, inaccessible input, or incomplete evidence. Return a distinct nonzero exit status for damage, inconclusive checks, and command or transport failure. Preserve the underlying CS error code and an optional trace ID in JSON.

## Build and distribution

`./build.sh` would configure the existing CMake project for Release, Clang and libc++, with Photon and the default SPDK AIO backend. A single CMake install manifest would enumerate the server, the toolkit, shipped utilities/scripts, SDK headers, exported CMake targets and the versioned Client library. The script would collect the runtime dependency closure of **every** installed executable and shared object, preserve SONAME links and set relocatable search paths for the executables and bundled libraries. Statically linked components belong in provenance and notices. Record and include required runtime-loaded plugins or data explicitly. Build-time compilers and development dependencies would remain prerequisites. CI would exercise the documented distribution and libc baseline.

The default invocation would populate `./output`. Support `./build.sh --output "$ARTIFACTS" --jobs 8` for CI and retain the existing CMake dependency-prefix inputs for local builds. Each release binary would find its libraries via an install RPATH relative to `$ORIGIN`. Require bundled libraries to resolve their own transitive dependencies after relocation. Report unresolved libraries before publishing the archive.

```text
output/
  kytestore-<revision>-linux-<arch>/
    bin/        kytestore_chunkserver, chunk_tools, shipped utilities
    lib/        libkytestore_client, runtime libraries, cmake package
    include/    installed SDK headers
    share/      licenses, third-party notices, operator documentation
    manifest.json
    SHA256SUMS
  kytestore-<revision>-linux-<arch>.tar.gz
```

The manifest would name production tools explicitly, include the shutdown utility and identify the existing Chunk and SPDK demos as examples. Interpreted utilities must declare their interpreter requirement. Benchmark drivers, fault-injection binaries and their development dependencies belong in an optional test bundle. The host contract would list the kernel, glibc/ELF loader and host configuration such as CA trust that comes from the deployment. A normal build would stage into a fresh directory and publish the package after checking dependencies, build paths, hashes and executability. Moving the package to a clean compatible host without the build tree or `LD_LIBRARY_PATH` must permit `chunk_tools --version`, a local metadata check, an SPDK AIO server restart and an SDK RPC via the packaged binaries. [Current install targets](../../CMakeLists.txt) · [Build prerequisites](../publish/build.md) · [Third-party inventory](../../THIRD_PARTY.md)

## Delivery order and acceptance

1. Ship the relocatable bundle, server status, online Chunk info and offline metadata/journal checks. Test Busy on an active disk, wrong data/meta pairing, truncated journal, a damaged checkpoint, moved installation and a missing runtime library. Hash the original inputs before and after offline inspection.
2. Add live and offline verification and manual repair using the existing repairer. Test sealed page repair, missing tail, whole replacement and missing replica installation, including changed identity, unavailable topology, trim overlaps, donor failure and lost replies. Keep bandwidth, memory and reporting bounded as disk size grows.
3. Add offline backup, validation, restore and staged metadata rebuild. Prove restore by starting on an isolated copy and reading known data. Interrupt a copy or rebuild before publication and verify that no partial output is accepted and that the original is intact.
4. Add per-replica export/copy, then extend to cluster migration when authoritative topology updates exist. Verify state, seal revision and content before any later topology switch. Use the same operation result and trace ID for diagnosis through the toolkit and server.

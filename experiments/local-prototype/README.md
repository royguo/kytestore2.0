# KyteStore 2.0: independent Chunk storage

This is the **first local persistence milestone**, not a distributed implementation.
The original source tree remains unchanged on this branch for reference. Build this
subproject independently; it has no S3/FS dependencies or third-party code.

## Implemented and tested

- Standalone C++17 contracts for topology, chunk metadata, SDK and per-write
  protection descriptors. These abstract interfaces are **not working services**.
- Configurable protection geometry validation and physical size accounting,
  including 4KiB fragment padding.
- Reference systematic Cauchy RS encoder/erasure decoder over GF(256), polynomial
  0x11d. Tests reconstruct all k-shard subsets for (2,1), (4,2), (8,3). This is
  a CPU correctness implementation, not SIMD optimized or network integrated.
  Corrupted shards must be detected separately before decoding.
- Single-owner-thread local immutable fragment store selecting named disk paths.
  Distinct paths do not imply distinct physical disks or failure domains.
- Exclusive publication using same-filesystem hard links, data fsync followed by
  directory fsync, including parent synchronization when creating disk directories; duplicate fragment IDs never overwrite previous contents.
- Read-after-reopen, explicit little-endian headers binding disk/fragment identity, size checks and a simple
  FNV-1a integrity check (not cryptographic, not production CRC32C).
- Tests for duplicate rejection, corruption detection, range/policy validation,
  multi-path selection and wrong-thread access rejection. Nested directory initialization and swapped
  fragment identity rejection are also tested.

Run `./experiments/local-prototype/scripts/test.sh` from the repository root, or configure the isolated experiment with `cmake -S experiments/local-prototype -B build-experiment` and run CTest.
The script needs a C++17 compiler, pthreads and Python 3. macOS clang 17 was tested.

## Not implemented

FoundationDB Root/Meta implementations, RPC, coroutine scheduler, RDMA, asynchronous
submit/reap IO, production/network-integrated EC, distributed replication/commit, distributed logical random writes,
background repair, topology membership, GC, a runnable ChunkServer daemon, and a
functional distributed SDK. No production benchmark or crash/power-cut test has run.
The local store uses blocking POSIX IO; thread affinity is **not** evidence of the
requested run-to-completion coroutine model. It buffers a whole fragment in memory. Its 256-byte header and buffers are not
4KiB-aligned physical direct IO; 4KiB is currently a payload contract only.

## Local prototype limitations

Use dedicated trusted directories and disposable data only. File creation uses
mkstemp; process death can leave temp files. A failure after publication can leave a
visible fragment despite an error return. The future intent/reconciliation protocol
must resolve this outcome; callers must not blindly rewrite the same ID. Remove is
an explicit local operation, not distributed safe GC. This prototype assumes one
owning process and thread per store and no hostile filesystem mutations.
fsync requests durability, but actual SSD/cache/filesystem power-loss behavior needs
platform-specific verification; macOS fsync is not a full hardware-flush guarantee.

See [architecture and staged acceptance](docs/architecture.md) and the exact
[reference codec format and verification limits](docs/codec.md).

## Local front-end protection integration (next checkpoint)

`LocalProtectedIo` now accepts protection policy on each Write, encodes or replicates
in the caller, persists every shard through the real local store, and only returns
a caller-owned receipt after all Put calls complete. Read verifies receipt-provided
checksums, skips missing/corrupt fragments and reconstructs EC data. Receipts carry
policy and codec version. This tests actual local files across directories, **not
independent hosts or a network protocol**. Those directories may share one disk.

The receipt is not persisted by this harness. Reopening files works only while the
caller retains the receipt; this is not a durable metadata map. A failed write can
leave partial fragments and returns no receipt. Cleanup and idempotency require
future intent reconciliation; no unsafe automatic rollback is attempted. No logical
random overwrite, repair scheduler, FDB or distributed SDK is implied by this test.

## Durable local logical Chunk checkpoint

`LocalChunkVolume` adds a one-chunk, single-process integration volume with a file
lock, up to 4GiB capacity, sparse zero reads, 4KiB-aligned logical random overwrites,
and expected-generation compare/check. It persists receipts and the page-to-extent
map in a checksummed manifest. New data fragments precede fsync+atomic rename of
the new manifest and directory fsync. Existing readers cannot coexist in another
process: this prototype takes an exclusive lifetime lock, not a distributed lease.
After an ambiguous publication error, the object refuses further access until it
is reopened; the caller must inspect the generation/content, not blindly retry.

This full-map rewrite is deliberately **not** a scalable metadata design or FDB
substitute. Receipts and overwritten extents accumulate without GC. Process-death
tests cover before manifest publication and immediately after rename, proving local
process restart behavior only, not power-loss durability. File fsync semantics and
hardware protection remain platform-dependent. Write IDs are unique per attempt;
there is no exactly-once application request-id deduplication yet.

LocalProtectedIo now binds the receipt shard index to the fragment ID suffix and
handles an absent configured disk as an erasure. Receipt integrity still requires a
trusted caller, or the local checksummed manifest in LocalChunkVolume. FNV checksums
are not cryptographic authenticity and cannot protect against malicious metadata.

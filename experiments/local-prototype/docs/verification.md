# Verification checkpoint (2026-11-16)

Measured on macOS with Apple Clang 17 in a separate worktree on branch
`kytestore-2.0`, base `07507704479ebd382177dc96fc68582ca465e56f`.

- `./v2/scripts/test.sh`: passed, including multi-directory writes, reopen/read,
  no-overwrite, malformed IDs/alignment, corrupted/truncated fragment rejection,
  owner-thread restriction, policy arithmetic and range validation. Review fixes
  additionally test nested new directories and whole-file wrong-ID substitution.
- Reference Cauchy RS codec: every k-subset tested for (2,1), (4,2), (8,3), plus
  duplicate/insufficient shard rejection. Independently authored Python log-table
  oracle matches every parity byte for those geometries. This is not third-party
  interoperability certification or distributed EC validation.
- `git diff --cached --check`: passed at checkpoint.
- ASAN+UBSAN builds/runs: two attempts made no further output and were interrupted;
  not recorded as passed. Exact stall stage/root cause not established.
- CMake/CTest: not run (cmake unavailable on PATH); plain compiler path used.
- Linux/direct IO/crash/fault-injection/FDB/RPC/RDMA/distributed EC: not tested or implemented.

Subsequent local integration checkpoint:
- Per-call replica(3), RS(4,2), RS(8,3) encode/write/read on real files passed.
- RS(8,3) read recovered after deleting three local shards and reopening the local
  engine with retained receipt; deleting a fourth correctly failed.
- Triple replica read survived two erased files; one corrupted RS(4,2) shard was
  discarded and reconstructed through the local checksum check.
- Existing file on the second target caused Write to fail without returning a
  receipt; first-target orphan is intentionally retained for future reconciliation.
- All k-subset EC tests now include full nonzero data shards and reversed shard
  order, in addition to padded inputs. No production performance claim follows.

Durable local-volume checkpoint:
- Mixed RS(4,2) initial write and triple-replica 4KiB logical overwrite preserved
  untouched pages after closing/reopening, with no caller-retained receipt.
- Stale generation and concurrent volume owner are rejected; holes read as zero.
- Child process exits after fragments before manifest publish: old generation/data
  survived. Exit immediately after manifest rename: complete new generation/data
  survived process restart. These are NOT sudden power-cut tests.
- Receipt shard-index swap is now rejected; removing a disk from configuration
  still permits recoverable erasure reads. Both regression tests passed.

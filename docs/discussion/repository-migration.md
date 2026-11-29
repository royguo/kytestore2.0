# Standalone repository migration (2026-11-16)

This repository is the new working home of KyteStore 2.0. The first code snapshot
is intentionally squashed, without importing legacy Git history or the old
object/FS implementation.

## Source and scope

- Original repository: `royguo/KyteStore`, branch `kytestore-2.0`.
- Original cloud commit: `12afb8bc9e102e8b8d305c29e2bf3a459f6b76c5`.
- Published original-repository commit: `93baea595629584e9dae02d92eeb83262d23e1de`.
- These source commits have the same complete source tree; their commit metadata
  differs because the earlier publication used GitHub's commit API.
- The initial snapshot promoted the original `v2/` subtree to the repository
  root, including source, tests, benchmark evidence, design notes and attribution.
  The standalone local storage prototype was retired on 2026-11-30. Its source
  and tests remain available in the [archived revision](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/experiments/local-prototype).
- Root `.gitignore` is specific to this standalone project. Existing build and
  run instructions were adjusted for the root layout; compiled artifacts and
  external Photon/libaio/SPDK sources are not copied.

## Public source snapshot (2026-11-23)

The public Git history starts with a single source snapshot. Earlier revision identifiers in the benchmark archive identify the checkouts used for those measurements. Use the recorded workload, device class and binary digests when comparing a new run.

Public copies of historical test records use a generic workspace path and a stable label for the benchmark host. Archive ownership metadata is normalized. The evidence manifest records the original and published SHA-256 digests for changed test artifacts. The timing samples, payload checks and reported test outcomes are preserved. [Evidence manifest](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/public-evidence.json)

## Verification

Fresh Debug and Release builds each passed all 12 tests after extraction to the
new repository root. The dependency-light fallback script also passed. These
builds use the same pinned external Photon and libaio libraries described in the
existing documentation. The file backend remains the
verified path. SPDK runtime qualification on physical hardware is still pending.
Run `scripts/test-file.sh` with `PHOTON_ROOT` and `LIBAIO_LIBRARY` set, or
`scripts/test.sh` for the dependency-light core path.

## Current limitations remain unchanged

Recovered historical chunks require reconciliation before ordinary service;
checkpoint hints do not reconstruct durable ACK boundaries. The measured cloud
overlayfs extension-submit stall remains unresolved. No production durability,
RDMA or distributed-repair guarantee is implied by moving repositories.

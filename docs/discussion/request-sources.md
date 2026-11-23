# Single-node request sources

The single-disk ChunkServer has three interfaces. They are intentionally not three independent storage execution paths.

| Source | API | Destination | Admission |
|---|---|---|---|
| User SDK | `PhotonChunkClient` | Data RPC port | Shared service-level admission gate |
| Internal node/recovery caller | `InternalChunkClient` | Same data RPC port and wire operations | **Same** gate, QPS, in-flight count and bytes budget |
| Operator | HTTP management interface | Separate loopback management port | Separate small bounded control-plane resource limits |

`InternalChunkClient` uses the same RPC transport as the SDK. Every connection verifies the receiver's node ID and disk ID before issuing a storage operation. The wire source tag selects the supported operations and labels their metrics. Target binding checks placement. Caller authentication and access control remain deployment concerns. [Wire protocol](../../include/kytestore/protocol/chunk_rpc.h)

## Internal worker contract

* Use bounded worker/connection counts. A client is owner-vCPU confined and serializes calls on one connection; use a bounded pool for parallelism.
* `Create`, `Append`, `Read`, `Trim`, `Seal`, `Delete` have the same semantics and errors as SDK calls. An append carries an expected logical offset, not an overwrite permission.
* `BUSY` means admission rejected before the chunk operation. The caller may reschedule with a bounded deadline and jittered backoff; the library does not silently retry.
* An Append may have completed before its response was lost. The managed Client refreshes the address of the same target and reconnects. It retries an individual request only if the transport confirms zero bytes were sent. A caller reconciles an uncertain write. A repair read view ends when its connection fails. [Recovery of Client connections](../publish/sdk.md#target-binding-and-reconnection)
* Shared admission bounds the combined pressure but does not promise foreground priority or starvation-free service. An internal flood can consume available permits and cause SDK `BUSY`. Foreground reservations/weighted scheduling are deliberately not claimed in this first version.
* Memory resource accounting lasts until response completion. A client disconnect does not cancel already executing storage IO.
* Configuration changes and stats remain usable through the bounded management interface when the data gate is full, but a blocked owner OS thread can stall both interfaces.

## Verification

`internal_chunk_client` runs TCP tests in both directions: an internal write occupying the gate causes SDK `BUSY`, and a user write causes repeated internal `BUSY`, with no extra storage writes. It tests shared online byte limits and reuse of the same connection after rejection. It also runs internal/user interoperation through `PhotonFileChunkFS` on the current filesystem, validating content and the create/append/read/trim/seal/delete lifecycle. These are single-node tests, not a distributed recovery stress benchmark.

`Trim(id, offset, length)` discards an existing aligned interior range (4082-byte logical payload pages), preserving logical length and offset mapping. It is not truncate/append rollback and not a raw NVMe command. The final data page cannot be trimmed; refer to the storage layout contract for alignment and recovery guarantees.

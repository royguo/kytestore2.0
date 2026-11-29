# Retrying Append on a full disk and querying state after journal failure

On 2026-11-20 this test used independent 64 MiB SPDK AIO images on `/data00`. The full-disk experiment used a Release ChunkServer and the public C++ SDK. The lifecycle comparison used the same revision with fault injection enabled. The baseline was `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` plus the working-tree changes at the time. The record includes binary fingerprints, RPC outcomes and byte digests for each build. [Verification record](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-append-retry/summary.json)

## A large Append can partially write before returning NoSpace

The target was a thinly allocated Chunk containing 317 bytes. Preallocated Chunks exhausted the free clusters in the same spdk blobstore. The SDK then issued a 1,567,488-byte Append with an automatically assigned offset. Batches in the allocated cluster completed, and the device returned ENOSPC when the next cluster was requested.

| Observation point | Results on three independent images |
|---|---|
| First Append | The SDK returned `NoSpace` and assigned offset `UINT64_MAX`. The error detail identified the pending write-tail recovery. |
| Before restarting | GetInfo reported EOF 317 and `WRITE_RECOVERY_REQUIRED`. All 317 previously acknowledged bytes matched. |
| Orderly shutdown and restart | EOF was 1,040,910. The additional 1,040,593 bytes matched the prefix of the failed request byte for byte. |
| Free space and automatically append the entire request again (two runs) | The retry succeeded at offset 1,040,910. After another restart, the Chunk contained the original data, the first attempt’s prefix and the complete second request. The prefix was duplicated. |
| Free space, verify the prefix and append only the remaining bytes (one run) | Appending the suffix at the verified EOF produced EOF 1,567,805 after restart. The SHA-256 of the entire range matched the expected value. |

The SDK did not automatically resend this request. Duplication occurred when the caller interpreted `NoSpace` as proof that zero bytes had been written and retried the entire input. A single writer that knows the starting offset and bytes can wait for tail recovery, verify the stored prefix and append the remainder at the expected offset. With multiple potential writers or no authoritative start, first reconcile against the higher-level commit record. Distributed retry handling needs separate structured outcomes for a write known to have been rejected and a write still awaiting confirmation, preserving the underlying cause in both cases. [Write failure handling](../../src/chunkserver/local_chunk.cc) · [Full-disk regression](../../tests/chaos/aio.py)

The adopted policy retains valid suffix data. Recovery preserves the part of B that reached disk. The caller checks the offset receipt before resuming the write or marking the replica read-only. A remains readable on the shared tail page after page verification. [Append semantics](single-node-api.md)

## GetInfo after a journal failure (fixed)

Before the fix, the test deleted a Chunk containing 8,611 bytes. One I/O fault occurred before the journal write and another after the write but before synchronization. Both Deletes returned `IoError`. GetInfo then returned `OK / Writable / 8611` in both cases, although Read on a healthy Chunk on the same disk already returned `JournalUnavailable`.

| Operation | GetInfo during a fault before the fix | Restart after an error before the journal write | Restart after a sync error following the record write |
|---|---|---|---|
| Delete | `OK / Writable` | The target remains readable and all 8,611 bytes match. | Recovery reports Deleted. Read returns ChunkDeleted. |
| Create | `NotFound` | GetInfo still returns NotFound. | Recovered as an empty Writable Chunk. |

With the fix, GetInfo checks the node journal before consulting the in-memory directory. The same four faults produced 12 queries across the target, a healthy Chunk and an unknown ID. Every query returned `JournalUnavailable`. After forced termination and restart, each target matched the replay result in the table. The healthy Chunk matched byte for byte on all four runs. The caller can confirm lifecycle outcomes after replay. [GetInfo implementation](../../src/chunkserver/local_chunk.cc) · [SPDK AIO verification](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-append-retry/journal-fence.json)

The same tests covered network disconnects, I/O deadlines, checkpoint publication, reclamation after deletion and process interruption. Across three targeted runs, all 1,536 ordinary write/read pairs matched byte for byte. One further complete single-node run passed all 69 observations. [Targeted results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-append-retry/targeted-rounds.json) · [Full matrix](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-append-retry/full-matrix.json)

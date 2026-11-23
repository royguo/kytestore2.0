# Chunk lifecycle and restart recovery

The terminology and policy are defined in [Chunk model](chunk-model.md).
This implementation follows the best-effort single-node contract updated on 2026-11-20.

## Authority and ordering

`MemoryLocalKV` stores the logical Chunk ID, local physical identity, creation options, observed EOF, read bound, seal time and lifecycle `chunk_journal_sn`. It records the phase (Unsealed, Sealed or Deleted) independently of replica health (Healthy, BrokenReadOnly or BrokenNotAvailable). The public five-state summary is derived from that pair.
The directory is reconstructed from `chunk_meta_checkpoint` and `chunk_op_journal`; ordinary
Ordinary Append and Read bypass the lifecycle journal. Verified page repair journals the remaining range or the restored health. Growing a spdk blob past its current geometry requires a metadata barrier before the new extent is used.

The journal uses format **13**, 4096-byte O_DIRECT records, disk identity, CRC32C and
contiguous absolute chunk_journal_sn. A dedicated worker waits for `fdatasync` before confirming each lifecycle
operation. This same journal is used by both file and SPDK runners. SPDK data
can live on an AIO image or NVMe while its checkpoint/journal lives in a separate
filesystem metadata directory. The first version does not store the OpJournal
inside Blobstore.

- Create: create and persist the physical object/mapping, persist Writable in
  the journal, then publish in memory. Uncommitted physical objects are orphans.
- Seal writes and flushes data and footer, persists Sealed, then publishes it.
  If recovery finds a valid footer for a known Writable Chunk, it journals Sealed
  before opening RPC. A caller that missed its Seal response can query the outcome.
  A later damage record remembers that the Chunk was sealed, including when the seal time was zero.
  Whole replacement and journal replay both reject reopening that Chunk as Writable.
- Delete gates new access, persists Deleted, publishes the tombstone, drains existing
  readers and reclaims the physical object. Create takes a caller-supplied ID.
  A live ID returns AlreadyExists. Pending deletion or reclamation returns Busy.
  After reclamation and its persistence barrier, an explicit Create can use the
  same ID for a new empty Chunk. Cluster-wide uniqueness belongs to the caller.
- MarkBroken records a missing authoritative mapping or proven local corruption. A foreground device read failure persists BrokenNotAvailable. A data-page integrity failure persists BrokenReadOnly and its page range. A rejected Append that never submitted data leaves health and EOF unchanged. If a data submission may have modified the device, the CS returns OutcomeUnknown with the underlying error, serves the previously published prefix and verifies any shared tail. The persisted pending range survives restart. The SDK can resolve it with an authoritative seal decision. A journal failure fences the store because lifecycle persistence is unavailable.

Only lifecycle operations serialize through the cooperative lifecycle gate.
Ordinary data IO stays on its Photon owner. Filesystem `openat`, allocation and
lifecycle sync can still block or involve a worker; this is not a claim that
all filesystem operations are nonblocking.

## Replica publication and isolation

A successful SealAt fixes the specified local EOF. A conflicting retry returns the observed EOF. V13 journal records and checkpoints store phase and health separately, including a persistent read boundary for a sequence-inverted suffix. Recovery IO retries derive their target from the phase. A valid-CRC page after a known inversion stays outside the readable range across restarts.

An Install record publishes a verified new physical instance from an absent directory entry. A Replace record names the previously selected damaged UID. Recovery applies the same preconditions during checkpoint construction and journal replay. A single-node maintainer reclaims unselected repair objects after local readers release them. For an absent canonical Create object, the file backend requires a matching header-only file. The spdk blob backend validates the mapping, header, allocation geometry and zero contents of allocated space, including the footer slot. Ambiguous objects remain available for operator inspection. [Repair and installation contract](chunk-repair.md)

## Chunk metadata checkpoints and replay

The independent 4 KiB `chunk_meta_checkpoint.head` names the current and previous
`chunk_meta_checkpoint.<generation>` and their cutoff chunk_journal_sn. It carries the disk
identity and CRC32C. A journal segment header records its base chunk_journal_sn. Segment
boundaries and checkpoint cutoffs can differ.

Inside the append mutex the owner captures the last published checkpoint, a bounded
durable prefix and a read-only FD pinning the active inode. A checkpoint worker
reads the previous checkpoint and the captured journal range, validates each
transition and streams the new directory in strict Chunk ID order. Writable length
hints come from bounded owner-side lookups matching the lifecycle chunk_journal_sn. Data RPCs
and lifecycle appends can run throughout checkpoint construction and publication.
Per-round journal changes use at most 4 MiB, further limited by the configured
metadata byte quota. Additional rounds catch up when necessary.

Persistent writes for pages, journal, checkpoint, head and disk identity use
direct IO. The checkpoint writer encodes into an aligned 64 KiB buffer and sets
the exact file length before syncing. It syncs the body and its directory entry
before syncing and atomically renaming the head, then syncs the directory again.
On a process crash before the rename, the previous head still selects the recovery
chain. After rename the new head selects the new chain.

The active segment defaults to 65,536 events. At capacity the writer syncs a new
segment header, hard-links the old log as `chunk_op_journal.<end_chunk_journal_sn>`, syncs the
directory, atomically replaces the active name and syncs the directory again.
The maintainer receives a checkpoint notification even when periodic checks are
off. Retention preserves both head-referenced bodies and all journal segments
required from the previous cutoff through the active tail. An archive linked
before a crashed rename is reconciled against the live inode at startup.

On restart, a valid head selects its current checkpoint. Only a missing or corrupt
body permits fallback to its named predecessor. With no head, recovery needs a
complete journal from chunk_journal_sn 0. The reader follows segment boundaries back to the
selected cutoff and replays forward in bounded batches, checking the disk ID,
CRC and every expected chunk_journal_sn. A release must name the original Delete chunk_journal_sn. A new
Writable lifetime starts at zero length. Resource and IO errors abort startup.
A corrupt head or missing required segment also aborts startup. A failed in-memory
publication of a durable lifecycle change fences the store and prevents a new head
from authorizing history collection.

An initialized store with a missing journal refuses startup, including before its
first checkpoint. File bootstrap requires a newly created disk identity; persistent
SPDK bootstrap requires explicit formatting of a fresh image. The absence of files
in the metadata directory does not establish that the separate Blobstore is empty.

An incomplete journal record, bad CRC, disk identity mismatch or chunk_journal_sn gap refuses
startup and preserves evidence. Best-effort data recovery does not guess missing
Create/Delete history. The active segment's last contiguous valid chunk_journal_sn and the
checkpoint cutoff are the local lifecycle authority. An external rollback that
removes whole records at the end of the active segment can leave a valid shorter
history. The journal alone cannot distinguish that case from a write that never
reached it. A surviving footer supplies independent physical evidence for Seal.
Startup work is proportional to the
directory and the retained suffix needed for the selected cutoff. Checkpoint loading uses 256-record decode batches and builds an
unpublished directory; full validation precedes a container swap. It no longer
retains a full decoded vector. Failed candidates release their allocations and
leave the output unchanged before any fallback. The shared metadata byte quota
and record ceiling apply to Create, checkpoint loading/writing and journal replay;
MetadataLimitExceeded aborts startup and never triggers corruption fallback.
Physically reclaimed tombstones consume quota until their journaled release. See [metadata capacity](metadata-capacity.md).

The permanent header, data pages and footer use format **7**. The Blobstore type is **KyteChunkV7** with the `kyte.chunk-identity.v1` identity xattr. Each 256-byte record in a **V13** checkpoint body stores the local unique_id, physical mapping, phase, health, EOF, read bound and recovery intent. A journal or checkpoint with a different version fails validation. [Metadata encoding](../../include/kyte/protocol/metadata_format.h)

## Data recovery

Only authoritative IDs become visible. Unknown files/spdk blobs remain excluded.
Missing or ambiguous known mappings become BrokenNotAvailable and require external repair.
After retryable recovery IO fails, the journal and checkpoint retain the phase and
set the recheck flag on the BrokenReadOnly replica. The maintainer derives the recheck target from that phase.
Startup checks whether each Deleted ID still has a physical object. An existing
file or spdk blob stays Deleted and enters background reclamation. Other IDs can serve
immediately. Create on that ID returns Busy until reclamation succeeds. Retrying
the physical delete preserves the original tombstone chunk_journal_sn. Once released, GetInfo, Read and repeated Delete return NotFound, including after fallback to the preceding checkpoint. An explicit Create can then start a new lifetime. If enumeration finds unidentified physical spdk blobs, a missing locator alone cannot prove reclamation.
The file backend closes each inspected FD immediately; spdk blob enumeration retains locators
instead of open handles. Public visibility is decided by the authoritative directory.

- Sealed: validate a 4096-byte footer containing ID, format version, logical
  length, seal time and footer CRC32C. File extent must match the permanent header, data pages and footer. SPDK reserves its final physical page for the footer. No full payload
  scan is required; ordinary reads still validate page CRCs.
- Every data-page CRC includes a canonical little-endian context of format, Chunk
  ID, unique_id and logical page index, followed by valid length, the 64-bit write sequence, payload and padding. A
  complete CRC-valid page moved to another address must fail Read.
- SPDK checks the recovered spdk blob against the immutable capacity and provisioning mode from its own directory entry. The physical extent may include one crossing write and a footer. Changing the default capacity affects future Create requests.
- For Writable, check the final file page or the spdk blob's reserved footer slot.
  Recovery accepts a canonical CRC-valid footer with the correct ID, version and
  a length consistent with the file extent or spdk blob capacity and the known length.
  It preserves the seal time and physical footer, including on empty Chunks.
  On files the recovered footer must pass `fdatasync` before journaling the Seal.
  Persistent SPDK devices flush once before loading the Blobstore. Failure of this
  device-wide barrier stops startup.
  A recognizable invalid file footer or an invalid nonzero spdk blob footer slot
  sets BrokenReadOnly. Without a footer, the scanner checks the page containing the last
  checkpointed byte and its predecessor, then scans forward. A decrease in write sequence sets BrokenReadOnly and bounds reads at the first out-of-order page. The logical offset counts 4082 payload bytes per page.
- Every file and spdk blob starts with a permanent header in physical slot zero.
  Recovery checks its CRC32C, Chunk ID, unique_id and creation options against the directory.
  Normal data IO starts at slot one. The footer and data-page CRC bind the same unique_id.
  Thin provisioning allocates the header cluster at Create. [V7 layout](../publish/chunk-layout.md)
- The first physical zero slot sets Writable EOF to its logical start. A valid short page ends at its recorded byte count. A full data page whose payload contains only zeros still has a valid encoded header and follows the normal data path. A shorter observation sets TailRolledBack. Recovery leaves later physical slots in place.
- A nonzero malformed or CRC-invalid scanned page sets BrokenReadOnly. Recovery continues checking later slots. Subsequent reads verify every page in their requested range. Earlier pages covered by the checkpoint are checked on read. Only Sealed chunks accept Trim. Append returns the replica identity and observed EOF on an offset mismatch. The caller can conditionally mark that incarnation read-only. Offset and CRC agreement alone cannot establish the freshness of same-address data across replicas.
- Multiple chunks are inspected concurrently using bounded owner fibers. Each chunk probes the checkpoint boundary and reads subsequent aligned page batches in logical order.
- A local read returning EIO or ETIMEDOUT gets three startup attempts in total.
  File sync for a newly discovered Seal follows the same retry policy on EIO,
  ETIMEDOUT or ENOSPC. Each retry starts from the journaled state,
  with cooperative waits of 1 and 2 ms. Exhaustion stages BrokenReadOnly with its original
  target and continues scanning the other objects. Resource exhaustion, shared
  metadata failure and failed rollback writes or flushes still abort startup.
- After the entire data scan succeeds, recovery journals confirmed damage,
  deferred inspections and recovered Seals before accepting requests.
  A resource failure during the scan leaves the journal available for another
  attempt. A missing authoritative object is BrokenNotAvailable.
  Recovery binds a temporary checkpoint writer so a full journal can rotate while
  persisting these transitions. Pending transitions are withheld from checkpoint
  publication until individually journaled, including across multiple rotations.

The process has one maintenance scheduler on a helper CPU. It waits for monotonic
one-shot timers and signals a separate parked owner fiber for each enabled job.
Each job rearms its timer after it finishes. A suspended recheck occupies one job
slot and checkpoint can still run. Each job has at most one outstanding invocation.

The checkpoint interval defaults to 60 seconds. Setting it to zero keeps the
five-second recheck and journal capacity rotation active. The recheck first reads
the pending counts. With pending work it visits up to 256 directory slots at a time,
yields between candidates and batches, and handles retryable Broken objects and
outstanding physical deletes serially. Inspection, SPDK callbacks and directory
publication stay on the storage owner. A pending native IO can retain a handle,
DMA buffer and IO slot. At IO depth one it can exhaust data capacity until
completion or process restart. Independent control requests can still run.
During the inspection and journal commit the object remains BrokenReadOnly. Reads within the known extent still verify the physical identity and requested pages. A successful
inspection restores its verified state. A Writable target with a valid footer becomes
Sealed. A failed read keeps the same pending target and chunk_journal_sn. Proven corruption clears
the pending target and records BrokenReadOnly for page or footer damage, or BrokenNotAvailable for an untrusted mapping or header. Delete can cancel a pending recheck and returns
Busy while that object's recheck is in progress. Reopening requires a storage barrier
and a synced lifecycle record, including when an earlier tail cleanup had an uncertain
flush. GetInfo exposes `KYTESTORE_RECOVERY_RETRY_PENDING`, and metrics expose
`kytestore_chunkserver_recovery_pending_chunks`. A device request that never delivers
a completion can still hold its owner coroutine and DMA loan.

Observed length is **not** an ACK boundary. It can include an unacknowledged
Append or lose a damaged suffix; a multi-page Append is not crash-atomic.
There is no data WAL, per-Append fsync, request deduplication or exactly-once
reconstruction. Successful Seal adds the data/footer persistence barrier;
successful ordinary Append means IO completion.

## Validation and remaining limits

Tests cover checkpoint + journal replay, legal transitions, journal refusal,
footer mismatch, missing mappings, orphan exclusion, tombstones, pending Seal,
torn suffix rollback, append after rollback and a second restart. Fast recovery
intentionally permits an unchecked prefix; read tests verify it still fails on
CRC/length errors. Snapshot tests exercise both scalar and batched paths.
SPDK tests run malloc bdev and persistent AIO images, including SIGKILL of the
actual standalone server and C/SDK binary readback. These are process-crash tests,
not power-cut or real NVMe device-failure certification.

The stage-1 tests additionally exercise 50 healthy Chunks under NOFILE=32, actual
heap-budget rejection, recovery timeout, RPC and Photon stack OOM, multiple rotations,
newest-checkpoint corruption, missing archive segments, segment switches, crashes around head publication and directory publication
failure after journal commit. See [hardening plan](single-node-hardening-plan.md)
for fresh results and [memory budget](memory-budget.md) for accounting boundaries.

Internal clients address page repair, whole replacement and installation by logical Chunk ID.
Readers pin the selected local instance. The maintainer reclaims retired repair objects and provably empty, unowned Create objects. An unowned physical object with data or ambiguous identity can still occupy the ID and requires reconciliation. [Repair contract](chunk-repair.md)
The one-generation fallback is not a guarantee against repeated independent
checkpoint/journal corruption; retained history itself must still be valid.

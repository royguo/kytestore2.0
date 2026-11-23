# Single-node discard (Trim)

`Trim(id, unique_id, offset, length)` discards interior pages of the selected local replica. A delayed request carrying a previous instance UID cannot alter a replacement. The logical byte length,
Sealed status, journal chunk_journal_sn and checkpoint are unchanged. No application
trim bitmap, sidecar or journal record is added. The distributed contract assigns the
complete discard list to MetaServer. It commits the effective ranges for the sealed
Chunk before physical Trim notifications. A replica may miss a notification and keep
the original bytes. Repair fetches the list with the source topology. The single-node
implementation exercises this boundary with a mock. [Repair contract](../publish/replica-repair.md)

## Restricted v1 contract

- Only a Sealed chunk accepts discard. A Writable chunk returns Conflict.
- The Chunk SDK rounds a byte range inward to complete **4082-byte logical payload pages**.
  An in-bounds range covering no eligible page succeeds after checking the instance.
- The final data page must remain allocated, even when it is full. This retains
  the final data page as a length and CRC anchor.
- A supported request discards corresponding whole 4096-byte physical pages.
  Reads of that region return CrcFailed with no successful payload; adjacent data and offsets stay
  unchanged. Retrying the same request is harmless.
- Sealed chunks may discard non-final data pages; their footer and length
  remain unchanged. This is logical data invalidation, not a hint preserving the
  old contents, and does not offer secure erasure of media.
- The raw physical Trim RPC rejects unsupported, unaligned, empty, final-page or
  out-of-range requests before touching storage.

The default SPDK engine zeroes only allocated extents and flushes the device. A thin
replica rebuilt with an authoritative discard list may already have unallocated
clusters in that interval. Skipping these holes preserves their zero reads and
keeps repeated Trim from allocating physical space.

The experimental directory engine checks its filesystem with an anonymous temporary
inode: real hole punching plus SEEK_HOLE/SEEK_DATA must expose one whole page
between two allocated pages. Filesystems that conservatively hide holes are
unsupported. Reading an all-zero page does **not** mean it is trimmed, even if
SEEK_HOLE reports a hole: a lost extent is indistinguishable without additional
metadata. Both file and SPDK return raw zero pages to ordinary CRC validation.
They never synthesize a valid CRC for missing bytes. An all-zero interior page
fails that Read without fencing the whole Chunk; the final length anchor remains protected.

## Synchronization and errors

RPC serializes Trim with Append/Create/Seal/Delete for the same chunk. Direct
LocalChunkStore callers must obey the same pre-existing single-mutator contract.
Trim drains already-started readers and temporarily returns BUSY to new reads;
normal Append still permits concurrent reads. The directory engine uses the disk's lifecycle
worker for fallocate and fdatasync, yielding its Photon owner. Lifecycle workers
are not the same-thread ordinary data IO path. A successful Trim waits for
fdatasync. Errors after fallocate may leave a partially or fully discarded range;
there is no rollback or all-or-nothing range guarantee. Before successful ACK,
a crash may expose old or zero contents depending on persisted filesystem state.
After success, durability relies on the filesystem/device's sync contract.

The implementation cannot distinguish intentional discard from an external
process punching holes or filesystem extent-metadata corruption. Holes have no
stored CRC, so none may authorize a successful zero-filled Read. This follows
the user's contract allowing CrcFailed on trimmed data while preventing silent
zero substitution for unexpected extent loss. The earlier zero-page synthesis
was removed after reproducing this failure through the real standalone server.

## Other operation coverage and fix

Append, byte-range Read, Create, Seal and Delete already use the real Photon TCP
client and local O_DIRECT/libaio file backend. Lifecycle tests additionally cover
restart, corruption, delete/read races, and trim/reader exclusion. Delete now
retries physical reclamation when a Deleted tombstone was persisted but a prior
unlink failed. Repeated deletion does not append another tombstone. After
reclamation and sync, a caller can explicitly create a new empty Chunk with the
same ID. Startup exposes only objects in the recovered directory.

No claim is made that filesystem open/fstat/extent queries cannot block the
owner. This remains a local-filesystem limitation separate from the asynchronous
page data path and worker-executed maintenance operations.

Verification on the current cloud filesystem includes a measured decrease in
`st_blocks` with unchanged `st_size`, aligned sparse extent discovery, CrcFailed reads
through SDK, unchanged journal chunk_journal_sn, repeated Trim, restart recovery, rejection of append after
Seal, rejection of invalid ranges, reader exclusion and an allocated all-zero
page remaining CrcFailed. An unrequested punched hole is also rejected before and
after restart, with the unaffected suffix still readable. These are software/in-process restart tests, not a
power-cut or hardware cache-failure durability qualification.

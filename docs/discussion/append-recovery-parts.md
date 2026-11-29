# Append fragment integrity (historical alternative)

2026-11-20 The selected prefixes for retaining data have been saved. The current data page follows the standards of V7. Any bytes already written during the recovery process will also be retained. The client will decide how to continue writing data or isolate certain parts of the data based on actual EOF conditions. The following details describe the abandoned shard designs. [Current Append contract.](single-node-api.md)

The units for recovery are based on original SDK Append operations. A single RPC can aggregate multiple calls. If A is complete and only a portion of B has been written, A should be retained, while the remaining data of B should be cleared. The starting point of B can then be used as the new EOF for further appends. As long as the boundaries and old data can be verified, the Chunk can remain writable. This alternative approach requires changes to the protocol and recovery behavior. For the current implementation, refer to [V7 layout.](../publish/chunk-layout.md).

## Disk write boundaries

It is recommended to assign a SDK Append number based on the physical data page, including the old end pages that are modified this time. The shards in the same call use the same `write_seq_sn`. In addition to the 14 B header of the current data page, consider the following three little-endian fields, all of which are covered by the page CRC32C.

| Field | Size | Purpose |
|---|---:|---|
| `part_index` | 2 B | Serial number of the current page in this append operation, starting from 0 |
| `total_parts` | 2 B | The number of physical pages spanned by this append operation, with a minimum of 1 |
| `first_page_prefix_bytes` | 2 B | The number of bytes confirmed in the first physical page before the append. Each shard records the same value, allowing recovery from any trusted shard to restore the write starting point |

This layout has 4,076 B of user data remaining per page. With a maximum single transfer size of 64 MiB and the worst-case alignment, a single transfer can involve up to 16,466 pages. Both 16-bit indexes are sufficient for this purpose. The starting point of the user data for this append operation is determined by subtracting `part_index` from the logical page number, and then adding the offset within the first page.

The old end page may contain data written successfully twice. In V7 testing, the first write filled one page, and 317 B was written on the next page. The second write filled the end page and continued across pages. The write sequence number of the old end page is updated with the second write, and all 317 B were correctly recorded. During recovery, the subsequent Append operation can legally replace the last short end page of the previous Append operation. The scanner needs to recognize this connection, and during cleanup, the prefixes on the shared pages must also be retained.[Reuse of append and tail pages](../../src/chunkserver/local_chunk.cc) · [SPDK AIO measurement](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-append-retry/journal-fence.json)

## Recovery and cleanup

- Starting from the released checkpoint EOF, the subsequent new data will be verified. For a complete group, the page CRC, physical location, write sequence number, shard index, and total number must be consistent. Additionally, the transition between the two writes at the shared tail page must be verified. Only after a group passes the verification can it be included in the eligible EOF.
- Even if the first piece is missing, it is possible that only the subsequent pieces remain. Following the V7 approach of "ending immediately upon encountering a zero-page or short-page" may miss this situation. It is possible to wait for the first small group of pages to complete before issuing the remaining pages, and to probe the remaining positions of that group when a suspected EOF is detected. The impact of the group size and the I/O for a single 4 KiB Append operation needs to be compared on SPDK AIO. This order covers the process shutdown semantics of existing direct I/O, while the write order after a device power failure depends on the device's persistence guarantees.
- Upon discovering a verifiable incomplete B, the subsequent writing of this Chunk is postponed. The verified A and earlier data remain readable. The first shared page retains the old prefix, the bytes of B are cleared, and the CRC is recalculated. The other written data pages belonging to B are directly cleared. The thinly allocated unallocated regions have been read as zero. After successful cleanup and confirmation of synchronization, additional writes can be initiated from the starting point of B. If the cleanup I/O temporarily fails, only this Chunk remains in a pending state and is retried. Only when the data verification fails or the ownership of the write cannot be safely determined, such as in the case of corruption, will it be handled according to the original Broken isolation policy.
- Cleanup must be able to continue after a shutdown. For example, the last trusted page containing the cleanup boundary can be rewritten later. First, synchronize the remaining pages, then restore the old prefix of that page and synchronize it. If persistent cleanup tasks are used, the creation identifier and range of the Chunk should be saved simultaneously, covering the checkpoint rotation and reconstruction with the same ID. Acceptance must be interrupted at each stage of cleanup and the disk read again. Keep the original EOF when no data has been written. Retain the complete request if data has been written to the disk but the response is lost, and reconcile at the original offset by the upper layer.

## Batched RPCs and caller-visible results

The current client aggregates multiple SDK Append requests for the same Chunk into a single RPC, allowing the server to receive a continuous payload. To restore the original call, the aggregated RPC must include the length of each call and incorporate the request CRC. The server needs to maintain a boundary that can identify the last complete call when multiple calls share one page. I/O can still be submitted in batches within one RPC. [Client aggregation](../../src/client/client_core.cc) · [RPC encoding](../../src/client/chunkserver_client.cc)

| Evidence after a crash or write error | EOF after recovery | Application semantics |
|---|---|---|
| A complete, B never written | End of A | A effective, B can be appended at the original starting point |
| A complete, B partially written, both the content and boundaries of A are verified | After cleaning, it becomes the end of A | A effective, B fails entirely, restored to a Writable state that allows continued appending |
| Both A and B are complete | End of B | Both entries are effective, even if the response is not delivered |

When the connection is available, the aggregation response requires the client to complete each call separately. Complete A can return a success status and the actual offset, while B returns an error regarding the actual write operation. When the process exits or the response is lost, the client returns `OutcomeUnknown` according to the existing rules, and then proceeds to reconcile the data from the restored state. Acceptance checks should cover multiple transactions on the same page and across different pages, checkpoints between two transactions, ENOSPC, re-stop during cleanup, as well as re-adding data from the end of A and reading byte by byte.

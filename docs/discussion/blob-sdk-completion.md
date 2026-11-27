# Blob durability and range changes

The public C and C++ SDKs implement Sync, TruncateBlob and FTruncateBlob. Each metadata mutation carries an SDK-generated operation ID across MS failover. [Published SDK contract](../publish/sdk.md) · [MS service](../publish/metaserver.md)

```mermaid
sequenceDiagram
    participant App as Application
    participant SDK as Writer FIFO
    participant CS as Required active ChunkServers
    participant MS as MetaServer
    App->>SDK: AppendAsync(data)
    App->>SDK: Sync()
    CS-->>SDK: Earlier Append completions
    SDK->>CS: SyncChunk(chunk ID, local UID, physical EOF) in parallel
    CS-->>SDK: Completed device barriers
    SDK->>MS: SyncWriter(writer evidence, absolute EOF, flushed slots)
    alt An earlier group's Seal is outstanding
        MS-->>SDK: Busy
        SDK->>MS: Retry with the same operation ID before the deadline
    end
    MS-->>SDK: Committed durable end
    SDK-->>App: Status and absolute durable end
```

| Operation | Decision and recovery |
|---|---|
| Sync | MS can reuse historical Seal receipts. It validates the active tail in place. A subsequent write to a shared partial physical page uses a fresh group, preserving the prior prefix even if that write tears. |
| TruncateBlob | The SDK waits for MS to settle the active tail when fencing is needed. Physical EOF probes can reject an impossible extension. An observation alone cannot establish a successful append. A cut shortens the visible mapping and retires suffix groups. |
| FTruncateBlob | A confirmed active tail can count as the target group. An unconfirmed tail must first be checked in by its writer. The target and immediately preceding group stay addressable. MS publishes the retained start and schedules reclamation of earlier whole groups. |

The real cluster chaos suite exercises an unavailable flush target, short-lived disk loss, retained capacity reuse and cold restart on replica, EC_AW and EC_UAW layouts. [Chaos suite](../../tests/chaos/cluster_chaos.py)

## Reconciling a timed-out Append

Consider a three-copy Blob with a known prefix ending at byte 8192. The application appends a 4096-byte record. Two ChunkServers confirm the range and the third connection closes without a reply. The third disk may already contain the record. Retrying the same bytes as a new Append after takeover can create two logical records.

```mermaid
sequenceDiagram
    participant A as Application
    participant S as SDK writer
    participant C as ChunkServers
    participant M as MetaServer
    A->>S: AppendAsync(record A), then AppendAsync(record B)
    S->>C: Append A at the expected unit offsets
    C-->>S: Two valid receipts, one missing
    Note over S: Join issued units until the shared receipt deadline
    S-->>A: A completes with OutcomeUnknown
    S-->>A: Unsent B completes with Cancelled
    S->>M: Stat the Blob and its active group
    A->>S: Close or reopen the writer
    S->>M: Request close or takeover
    M->>C: Freeze and verify the tail
    M-->>S: Publish the adopted logical prefix
    S-->>A: Read the adopted range for reconciliation
```

| Evidence | Decision |
|---|---|
| All physical writes were rejected before storage and this public call has no earlier successful step | Refresh the MS view. The application can issue a new request after addressing the error. |
| Every required unit returned a validated receipt during the shared collection window | Acknowledge the exact public range once. This includes receipts received after the send deadline. |
| Some units acknowledged the write and a sibling failed, a receipt is missing, or a later stripe failed | Report `OutcomeUnknown`, invalidate the output range and hold the writer at its last acknowledged public request. Complete untouched queued dependents with `Cancelled`. |

The MS refresh retrieves placement, current instances and isolation state. An open writer can have acknowledged bytes beyond the last check-in. An individual CS EOF or MS Stat cannot identify an application record. After an unknown result, retire the writer and let MS fence the group and adopt its recoverable prefix. If the application needs exactly-once records, retain the expected Blob offset, length and stable application record ID or digest before submitting. Read and verify the adopted range before deciding whether to submit more data. A multi-stripe Append can leave a partial adopted range and needs application-level record framing or reconciliation. The general Blob API supplies no durable per-Append lookup key. [SDK contract](../publish/sdk.md#data-deadlines-and-write-receipts)

### Retry storms and disk recovery

At revision `1f38b8e`, dropping both receipts and issuing 256 more application Appends on the same writer produced
257 MS Stat calls and two original physical Appends. Coalescing the writer's failure refresh reduced the same workload
to one Stat and the same two physical Appends.

The SDK chaos case also places eight independent callers on one failed disk. Across 256 application retries they send
zero payloads while the disk is cooling. A read-only probe fails during the outage, the next probe succeeds after
the disk returns, and MS receives one inspection hint. A healthy placement continues to accept data. When its next
empty placement includes the offline disk, the writer asks MS for one replacement before sending user data.

The `single_disk_append_retry` process test stops one CS with its TCP connections open. It collects SDK, RS, MS and CS
log deltas during the retry burst, verifies the adopted prefix, and writes only the missing suffix. An EC request
crosses multiple stripes so recovery can exercise a nonempty missing suffix. A fresh process checks the final EOF and
every byte. [Chaos runner and replay commands](../../tests/README.md)

On 2026-11-27, seed `94771` ran the case three times on loopback with MySQL, one RS, two MS processes and seven
independent SPDK AIO CS processes. Each unresolved handle received 256 explicit retries. The SDK and all ten servers
emitted zero additional log bytes in those retry windows. The initial outage warning is outside that window.

| Layout | Bytes offered | Bytes adopted by MS | Bytes explicitly resubmitted |
|---|---:|---:|---:|
| Four replicas | 25,699 | 25,699 | 0 |
| EC_AW 2+2 | 24,576 | 8,192 | 16,384 |
| EC_UAW 2+2 | 25,403 | 8,192 | 17,211 |

In each run a second SDK opened four Blobs across the same seven disks. Three unresolved writers opened a shared
cooldown. The fourth writer received 256 local rejections, then appended exactly 4,096 bytes at offset zero after
the disk returned. Its SDK recorded one accepted MS inspection, one probe and one recovery.

The longer campaign (`--seed 4119 --rounds 3 --trials 14 --retry-storm-seconds 30`) kept a required CS stopped
while the application retried continuously for 30 seconds per layout. Each SDK issued one failure Stat and emitted
zero log bytes during the measured interval. The table includes background output from all ten server processes.
Those processes continued discovery, maintenance and periodic reporting while the application retried.

| Layout | Explicit retries | Server log bytes | Server warnings or errors | Bytes adopted | Bytes resubmitted |
|---|---:|---:|---:|---:|---:|
| Four replicas | 1,705,192 | 67,266 | 9 | 25,462 | 0 |
| EC_AW 2+2 | 904,152 | 70,289 | 21 | 0 | 24,576 |
| EC_UAW 2+2 | 1,635,736 | 46,838 | 10 | 0 | 25,542 |

The two campaigns obtained different adopted prefixes with the same EC geometry. The application used the actual
adopted EOF and compared its contents before supplying any suffix in both campaigns.

A fresh cluster held one disk of a four-replica Blob offline for 60 seconds with seed `94771`. The application
completed 3,159,980 alternating synchronous and asynchronous retries. The SDK issued one failure Stat and added zero log bytes.
The ten services emitted 82,064 bytes, including six warnings from the two MS processes. The successor verified all
25,864 offered bytes at the adopted EOF and appended the marker without repeating the original payload.

Apache BookKeeper treats a fenced entry as potentially written. Ledger recovery fences the old writer and establishes the last entry using quorum evidence. Google Cloud Storage supports resuming a specific upload by querying its persisted byte count. FoundationDB documents how retrying an unknown commit can execute the operation twice and recommends a stable identity for non-idempotent work. These protocols justify separating a known rejection from a missing acknowledgement. A durable operation identity would become relevant if KyteStore later offered transparent payload retries. [BookKeeper protocol](https://bookkeeper.apache.org/docs/development/protocol/) · [Cloud Storage resumable writes](https://docs.cloud.google.com/storage/docs/reference/rpc/google.storage.v2#querywritestatusresponse) · [FoundationDB transactions with unknown results](https://apple.github.io/foundationdb/developer-guide.html#transactions-with-unknown-results)

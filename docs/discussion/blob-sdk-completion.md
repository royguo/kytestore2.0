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

Apache BookKeeper treats a fenced entry as potentially written. Ledger recovery fences the old writer and establishes the last entry using quorum evidence. Google Cloud Storage supports resuming a specific upload by querying its persisted byte count. FoundationDB documents how retrying an unknown commit can execute the operation twice and recommends a stable identity for non-idempotent work. These protocols justify separating a known rejection from a missing acknowledgement. A durable operation identity would become relevant if KyteStore later offered transparent payload retries. [BookKeeper protocol](https://bookkeeper.apache.org/docs/development/protocol/) · [Cloud Storage resumable writes](https://docs.cloud.google.com/storage/docs/reference/rpc/google.storage.v2#querywritestatusresponse) · [FoundationDB transactions with unknown results](https://apple.github.io/foundationdb/developer-guide.html#transactions-with-unknown-results)

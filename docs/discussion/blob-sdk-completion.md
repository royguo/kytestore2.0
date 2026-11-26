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

# KyteStore documentation

| Area | What to look for |
|---|---|
| [Published documentation](publish/README.md) | The Blob SDK, control-plane services, Chunk storage and repair, and build instructions |
| [Development discussions](discussion/README.md) | Design rationale, proposals, reliability reviews, investigations and historical formats |
| [Benchmark archive](benchmarks/README.md) | Dated measurements with tested versions, workloads, environments and raw results |

## Follow a request

| Question | Sequence |
|---|---|
| Who protects an Append that leaves a partial stripe? | [Writer, data, parity and redo units](publish/sdk.md#ec-creation-and-healthy-io) |
| When does a read reach MetaServer? | [Opening and refreshing a read handle](publish/sdk.md#opening-and-refreshing-a-read-handle) |
| When can other readers see a new group? | [Publishing a UAW group](publish/metaserver.md#publishing-a-uaw-group) |
| How does a disk join the cluster and recover its local data? | [Disk registration](publish/rootserver.md#how-a-disk-joins-the-cluster) · [Restart inspection](publish/chunk-layout.md#seal-and-restart) |
| When does a repaired replica become visible? | [Repair and verified publication](publish/replica-repair.md#repairing-a-sealed-local-replica) |

The public Blob SDK reference covers creation, handles, append receipts and reads. [Blob API](publish/sdk.md#blob-interface)

Operators working on an individual disk can build the single-node Chunk SDK example. Contributors can find the language and diagram conventions in the documentation rules. [Chunk SDK example](publish/sdk.md#build-a-single-node-chunk-sdk-example) · [Documentation rules](AGENTS.md)

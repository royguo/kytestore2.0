# RootServer membership storage

RootServer owns the association between a node ID, disk ID, session and advertised endpoint. MetaServer owns Chunk placement, seal decisions and authoritative trim ranges. The initial single-node implementation used mock clients. This design guided the first distributed membership service. See the [published RootServer contract](../publish/rootserver.md) for the implemented behavior. [Existing membership contract](chunkserver-membership.md)

## Storage boundary

RootServer and MetaServer link the internal `kyte_metastore` library. The first backend is a user-provided MySQL 8.4/InnoDB database accessed with MariaDB Connector/C. Each service owns its persistence contract, physical schema and indexes. The shared library owns connection management, transaction outcomes and schema verification. Chunk data and local recovery stay on the owning CS.

A deployment account owns schema installation. RS may start first and wait for that step. Track versions by component in the selected database. Serialize competing migrations, verify the actual columns and unique indexes, and publish the version after verification. A migration must resume after an interrupted DDL statement. Ordinary service startup checks compatibility. [MySQL atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html)

The metastore has its own real-MySQL tests. Membership tests exercise interchangeable RS instances against one database, including lost replies, permanent binding and fencing.

## Registration and takeover

1. In a short read/write transaction check the permanent disk-to-node binding, current session, address, endpoint owner and node address rule. Update ownership and the reverse index together. Carry an idempotent registration attempt ID through a retry so an ambiguous commit cannot allocate a second session. A renewal compares its existing session before advancing its renewal counter and accepted period.
2. Keep the two-period takeover rule. One implementation can first observe the incumbent owner, session, renewal counter and accepted period. After more than two of those periods on the observing RS's own monotonic clock, retry in a transaction that rereads those values and conflicts with any successful renewal. A different RS or a restarted observer starts a fresh wait. For a node IP change, cover all live incumbent disks. An index scoped to the node avoids scanning the cluster. Expiry evidence is also needed for authoritative alive/resolve decisions. Avoid persisting process-monotonic deadlines or interpreting database versions as wall time.
3. Once replaced, the previous session cannot renew or publish membership. If the metadata backend is unavailable, allow outstanding CS leases to run to their last confirmed expiry and refuse new assignments or renewals that cannot be durably decided. On recovery, re-establish ownership before serving the route again. Cached addresses still require target binding at the CS.
4. A future singleton job can claim a lease and generation for that job. Each consequential state update verifies the generation transactionally. Exercise concurrent replacement, lost commit replies, RS restart, partitions and expired sessions before making the network client authoritative.


## Active-active service and boot order

Multiple clusters can share an administrative database. RS provisions each `cluster_id` with a stable metadata namespace and scopes every membership key and reverse endpoint to its cluster. RS accepts traffic on every instance. A registration transaction locks the node and affected disk rows and makes the receipt and route visible together. The SQL adapter also enforces one owner per advertised endpoint in that cluster. Each authoritative read goes to the same primary. A process-local observation of a competing lease can lengthen a takeover wait. Takeover still requires the primary to confirm the incumbent state inside the write transaction. There is no RS leader to discover before the first CS starts.

Disk discovery is a bounded keyset scan for MS. The API returns identity, endpoint and session as of one statement. MS rechecks individual targets as it makes decisions. A cluster-wide transaction spanning a sequence of list calls would hold resources for the duration of a client's traversal. The current consumer needs independent pages. Capacity observations, failure domains, draining policy and placement transactions can be added when their first consumers are implemented.

An RPC gets one short deadline. The CS maintainer owns the longer-lived task of obtaining a lease and reporting to MS. A failed dependency schedules a later call and returns control to the scheduler. This lets the process accept shutdown and serve permitted requests while another module starts. The listening RS returns an explicit readiness error until MySQL and the deployed schema are usable. MS can construct its RS client with unreachable endpoints and use it when it needs the disk directory.

## Acceptance properties

| History or failure | Property checked |
|---|---|
| Overlapping registrations and reads of one disk | A serialization exists that respects invocation/completion times and every observed session. Later barrier reads agree across all RS processes. |
| Racing claims on one endpoint and delayed heartbeat sequences | All instances return the same sole owner after completion. An older heartbeat cannot roll back a newer sequence. |
| Lost registration reply and RS death while a MySQL row is locked | Retrying the same attempt yields one receipt. Another disk progresses while the conflicting transaction is pending. |
| Database partition, RS fleet restart and private MySQL crash | Processes reconnect, acknowledged sessions persist and missing connectivity never produces an authoritative missing route. |
| Configured services starting late | A native MS instance discovers its first disk after RS becomes available. A real CS rejects data requests before its RS lease. After registration the same CS exchanges MS heartbeats, retries a dropped acknowledgement and serves SDK I/O. |

A successful chaos run checks the recorded histories and durable rows under its actual fault schedule. Physical disk power loss and failover to a different MySQL primary require separate deployment-level testing. [Chaos driver](../../tests/chaos/rootserver_chaos.py) · [Process tests](../../tests/ut/run_rootserver.py)

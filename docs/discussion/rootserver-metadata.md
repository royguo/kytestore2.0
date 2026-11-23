# RootServer membership storage

RootServer owns the association between a node ID, disk ID, session and advertised endpoint. MetaServer owns Chunk placement, seal decisions and authoritative trim ranges. The initial single-node implementation used mock clients. This design guided the first distributed membership service. See the [published RootServer contract](../publish/rootserver.md) for the implemented behavior. [Existing membership contract](chunkserver-membership.md)

## Storage boundary

RootServer and MetaServer link the internal `kyte_metastore` library. The first backend is a user-provided MySQL 8.4/InnoDB database accessed with MariaDB Connector/C. Each service owns its persistence contract, physical schema and indexes. The shared library owns connection management, transaction outcomes and schema verification. Chunk data and local recovery stay on the owning CS.

Deploy the schema before starting service instances. Track versions by component in the selected database. Serialize competing migrations, verify the actual columns and unique indexes, and publish the version after verification. A migration must resume after an interrupted DDL statement. Ordinary service startup checks compatibility. [MySQL atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html)

Validate the metastore independently against a real MySQL server before connecting RootServer. The next acceptance test runs two interchangeable RS instances against one database, exercising concurrent registration, fenced renewal, address resolution, and a lost registration reply.

## Registration and takeover

1. In a short read/write transaction check the permanent disk-to-node binding, current session, address, endpoint owner and node address rule. Update ownership and the reverse index together. Carry an idempotent registration attempt ID through a retry so an ambiguous commit cannot allocate a second session. A renewal compares its existing session before advancing its renewal counter and accepted period.
2. Keep the two-period takeover rule. One implementation can first observe the incumbent owner, session, renewal counter and accepted period. After more than two of those periods on the observing RS's own monotonic clock, retry in a transaction that rereads those values and conflicts with any successful renewal. A different RS or a restarted observer starts a fresh wait. For a node IP change, cover all live incumbent disks. An index scoped to the node avoids scanning the cluster. Expiry evidence is also needed for authoritative alive/resolve decisions. Avoid persisting process-monotonic deadlines or interpreting database versions as wall time.
3. Once replaced, the previous session cannot renew or publish membership. If the metadata backend is unavailable, allow outstanding CS leases to run to their last confirmed expiry and refuse new assignments or renewals that cannot be durably decided. On recovery, re-establish ownership before serving the route again. Cached addresses still require target binding at the CS.
4. A future singleton job can claim a lease and generation for that job. Each consequential state update verifies the generation transactionally. Exercise concurrent replacement, lost commit replies, RS restart, partitions and expired sessions before making the network client authoritative.

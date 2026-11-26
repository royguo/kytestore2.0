# Control-plane metastore

Build `kyte_metastore` with `-DKYTE_ENABLE_MYSQL=ON` and the MariaDB Connector/C development package. Its MySQL 8.4/InnoDB implementation links into control-plane processes. The shared schema manager can also be built and tested independently of a database driver.

The connection options are `KYTE_MYSQL_HOST` (default 127.0.0.1), `KYTE_MYSQL_PORT` (3306), `KYTE_MYSQL_DATABASE`, `KYTE_MYSQL_USER`, `KYTE_MYSQL_PASSWORD` and optional `KYTE_MYSQL_TLS_CA` for verified TLS. Use the writable endpoint of a single-primary database. Each service owns its tables in the selected database. Size each process pool with `KYTE_MYSQL_POOL_SIZE` (8). A free connection is awaited for `KYTE_MYSQL_POOL_WAIT_MS` (2000). Connect, socket read and socket write each have a driver timeout in seconds (`KYTE_MYSQL_IO_TIMEOUT_SECONDS`, default 3).

Each lease starts with autocommit enabled. Returning a lease resets the physical connection, rolls back any unfinished transaction and releases named locks even while the connection sits idle. The next borrower starts with the pool isolation policy and strict SQL conversion. An oversized value fails before insertion even when the server default would truncate it. The default is `READ COMMITTED`. An MS pool selects `SERIALIZABLE` for decisions over point and range predicates. RS uses committed reads and locks the rows that arbitrate membership. Use `Query` for SELECT, `Write` for parameterized DML, and `Admin` on a separate lease for deployment DDL. A transaction with a failed SQL statement cannot commit. Releasing an unfinished lease rolls it back or closes its connection. Driver calls are synchronous and belong on control-plane workers. [MySQL session API](../../include/kyte/metastore/mysql.h)

RS and MS check that the selected endpoint is writable and that InnoDB flushes redo at commit (`innodb_flush_log_at_trx_commit=1`). With binary logging enabled they also require `sync_binlog=1`. A read-only endpoint or unsafe durability setting returns `Unavailable`, including on authority lookups. Deploy one fenced primary, keep serving accounts unprivileged and promote only a replica containing all acknowledged transactions. Application-level operation IDs cannot recover history discarded by a database restore or asynchronous failover.

A pool or lock wait can return `Busy`. A database disconnect before commit aborts the business transaction. Losing the reply to COMMIT or an autocommit mutation can return `OutcomeUnknown` with its cause. Retry the same business identity on an authoritative instance. Driver warnings include the stage, endpoint, connection ID, status, MySQL error number and count since the previous warning. Each pool limits warnings to one per stage per 30 seconds. Connection, commit and authority recovery events have a separate limit. SQL values and credentials are omitted.

```mermaid
sequenceDiagram
    participant C as Control-plane caller
    participant S as RS or MS
    participant DB as Writable MySQL primary
    C->>S: Mutation with a stable operation identity
    S->>DB: Begin transaction and read the authoritative state
    S->>DB: Write the decision and its replay evidence
    S->>DB: COMMIT
    alt Commit acknowledged
        DB-->>S: Committed
        S-->>C: Confirmed result
    else Connection lost while awaiting the commit result
        S-->>C: OutcomeUnknown with cause
        C->>S: Retry the same intent and identity
        S->>DB: Look up the decision on the primary
        Note over S,DB: An existing receipt supplies the result. An absent receipt allows a new transaction.
    end
```

This sequence applies to replayable operations such as MS Create and RS disk registration. The service defines the identity and receipt for each operation. [Create transaction](../../src/metaserver/catalog.cc) · [RS registration transactions](../../src/rootserver/mysql/store.cc)

A service supplies an ordered schema plan. Apply takes a connection-scoped migration lock for the database and component, runs each resumable migration, checks the physical schema, then advances the component version. A concurrent deployer can retry Busy. Check validates the required version and current schema with read operations. A newer stored version is rejected. Both the migration and its verification must check required constraints and indexes. MySQL DDL may commit before the version record is written. [Schema manager](../../src/metastore/schema.cc) · [MySQL atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html)

For the integration suite configure `-DKYTE_TEST_MYSQL_INTEGRATION=ON`. Set `KYTE_TEST_MYSQL_USER` and, as needed, `KYTE_TEST_MYSQL_HOST`, `KYTE_TEST_MYSQL_PORT` and `KYTE_TEST_MYSQL_PASSWORD` for a dedicated test server. The fixture invokes the mysql client, creates a fresh database named with the prefix `kyte_ut_`, and removes it after the case. Give the test account DDL and DML privileges on that prefix. CI supplies a disposable MySQL 8.4 service.

# Control-plane metastore

RS and MS use PostgreSQL by default through libpq. Both services must select the same authoritative catalog for a cluster. The normal source build also includes the MySQL 8.4/InnoDB driver. Existing MySQL installations should set `KYTE_METASTORE_BACKEND=mysql` on both services before upgrading. Changing the selector connects to a different database. Moving an existing cluster's metadata requires a separate migration.

| Setting | PostgreSQL (default) | MySQL |
|---|---|---|
| Backend selector | Unset or `KYTE_METASTORE_BACKEND=postgres` | `KYTE_METASTORE_BACKEND=mysql` |
| Build dependency | libpq development files, `KYTE_ENABLE_POSTGRES=ON` | MariaDB Connector/C, `KYTE_ENABLE_MYSQL=ON` |
| Environment prefix | `KYTE_PG_` | `KYTE_MYSQL_` |
| Default address and port | `127.0.0.1:5432` | `127.0.0.1:3306` |

Append `HOST`, `PORT`, `DATABASE`, `USER`, `PASSWORD` or `TLS_CA` to the selected prefix. Set the database and user explicitly. The optional CA enables server certificate and hostname verification. PostgreSQL provisions tables in the database's `public` schema. Give the deployment account schema creation privileges and restrict schema DDL to trusted operators. Runtime accounts need access to the tables and the RS registration sequence. Per-process pool options use the same prefix: `POOL_SIZE` (8 connections), `POOL_WAIT_MS` (2000 ms) and `IO_TIMEOUT_SECONDS` (3 s).

RS makes lease decisions using the database clock and row locks at READ COMMITTED. MS uses SERIALIZABLE for catalog decisions, REPEATABLE READ for mapping snapshots and READ COMMITTED for worker claims on PostgreSQL. It fences a lost commit reply with an operation identity. Both drivers roll back unfinished transactions and release session locks when returning a pool lease. PostgreSQL bytea keys preserve binary ordering, catalog IDs retain the full unsigned 64-bit range and schema verification checks durable tables, columns, constraints and indexes. [Transaction API](../../include/kyte/metastore/sql.h)

RS and MS require a writable primary. PostgreSQL checks recovery state, transaction read-only mode, `fsync=on`, `full_page_writes=on`, and `synchronous_commit=on` or `remote_apply`. MySQL requires `innodb_flush_log_at_trx_commit=1` and, when binary logging is enabled, `sync_binlog=1`. Authority failures return `Unavailable` on reads and writes. Configure database replication and promotion to retain acknowledged transactions and fence the old primary.

A pool or lock wait can return `Busy`. A PostgreSQL serialization or deadlock abort returns `Busy` with cause `Conflict`. For a read or an idempotent control mutation the Client can then retry the entire RPC on the same endpoint within the original deadline and attempt budget. A database disconnect before commit aborts the business transaction. Losing the reply to COMMIT or an autocommit mutation can return `OutcomeUnknown` with its cause. Retry the same business identity on an authoritative instance. Driver warnings identify the endpoint, stage, status and native error. PostgreSQL reports SQLSTATE. Repeated failures are rate limited and warnings omit bound data and credentials.

```mermaid
sequenceDiagram
    participant C as Control-plane caller
    participant S as RS or MS
    participant DB as Writable SQL primary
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

This sequence describes explicit transactions, including RS disk registration. For a fresh Blob, PostgreSQL MS uses one parameterized `CALL` in an implicit transaction. The runtime account needs table access and execution rights on `public.kyte_ms_create_blob_v1`. Libpq sends the command and protocol synchronization in one exchange. MS waits for the complete result and an idle transaction before returning the Blob ID. This verified procedure uses transaction-local state, so a successful lease returns directly to the pool. Leases used for general SQL still reset session settings and release locks before reuse. [Create transaction](../../src/metaserver/catalog.cc) · [RS registration transactions](../../src/rootserver/sql/store.cc) · [PostgreSQL protocol](https://www.postgresql.org/docs/15/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY)

A service supplies an ordered schema plan. Apply takes a connection-scoped migration lock (database-wide for PostgreSQL, per component on MySQL), runs each resumable migration, checks the physical schema, then advances the component version. A concurrent deployer can retry Busy. Check validates the required version and current schema with read operations. A newer stored version is rejected. Both the migration and its verification must check required constraints and indexes. MySQL DDL may commit before the version record is written. [Schema manager](../../src/metastore/schema.cc) · [MySQL atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html)

CI uses disposable PostgreSQL 15 and MySQL 8.4 services. Enable `KYTE_TEST_POSTGRES_INTEGRATION` or `KYTE_TEST_MYSQL_INTEGRATION` and supply `KYTE_TEST_PG_USER` or `KYTE_TEST_MYSQL_USER`. Optional test settings include `HOST`, `PORT` and `PASSWORD` under the same prefix. The fixtures create a randomly named database for each case and remove it afterwards. PostgreSQL tests require `psql` and an account able to create databases. PostgreSQL integration exercises schema drift, durability, serialization conflicts, connection loss and real Blob operations. [Test guide](../../tests/README.md)

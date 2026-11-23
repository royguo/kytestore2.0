# RootServer membership

RootServer registers a ChunkServer's node ID, disk ID and advertised IPv4 endpoint. Multiple RS instances can serve traffic concurrently against the same writable MySQL 8.4/InnoDB database. ChunkServers contact RS over TCP. MetaServer placement, authoritative trim decisions and Blob allocation remain separate responsibilities.

## Deployment

Build with Clang, libc++ and the MariaDB Connector/C development package. Supply a database and credentials. Run the schema command once with a deployment account that can create and inspect tables. Start each service with credentials that can read the version ledger, inspect the schema and read and write the membership tables. All instances serving the same cluster must use the same database. [Metastore configuration](metastore.md)

```sh
cmake -S . -B build-rs -DKYTE_ENABLE_MYSQL=ON
cmake --build build-rs --target kytestore_rootserver
export KYTE_MYSQL_DATABASE=kytestore KYTE_MYSQL_USER=kyte
# Supply KYTE_MYSQL_PASSWORD through the deployment's credential mechanism.
build-rs/kytestore_rootserver schema apply
build-rs/kytestore_rootserver schema check
build-rs/kytestore_rootserver serve --listen=127.0.0.1 --port=9700 --workers=4
```

The default listener is 127.0.0.1:9700. Each worker handles one bounded request at a time. Set a reachable listener and provide each CS with a comma-separated list, for example `--rootserver-endpoints=rs-a.example:9700,rs-b.example:9700` or `KYTE_ROOTSERVER_ENDPOINTS`. CS uses Photon sockets, keeps a working RS as its preferred endpoint and tries alternatives within a shared three-second RPC budget. With an empty list, the CS uses its in-process membership service for standalone operation. The MetaServer heartbeat still uses a mock.

The membership RPC assumes a trusted internal network. Its first version uses plaintext TCP and has no peer authentication. MySQL connections can use verified TLS through `KYTE_MYSQL_TLS_CA`. Use a durable single-primary database with fencing on failover. Restoring an earlier database snapshot while old CS sessions are active requires coordinated recovery of those sessions.

## Registration, renewal and resolution

| Operation | Durable behavior | Caller action |
|---|---|---|
| Register | Bind the disk permanently to its node, allocate a session and record its random attempt ID in one transaction. A retry of the same live attempt returns the same session. | Keep the same attempt ID across a lost response or an RS switch. |
| Renew | Match the disk, node, endpoint and session under a row lock, then advance the renewal counter and expiry. | A superseded session receives Conflict. An expired session receives NotFound and may register with a fresh attempt. |
| Resolve | Look up the disk on its node and return its current live IP and port. | An unknown binding returns NotFound. An expired or fenced binding returns Unavailable. |
| Change endpoint | A new registration at the same endpoint takes effect immediately. A port change for the same disk or an IP change for the node waits for the conflicting disk leases. | Busy includes a retry delay in microseconds. A replacement at a reused endpoint fences its previous disk. |
| Storage or transport failure | A missing physical table, unreachable database or unconfirmed commit cannot grant a lease. | Retry using the same registration attempt or existing session. The CS serves only through its last confirmed local lease. |

The heartbeat defaults to 60 seconds and is dynamically configurable through `heartbeat-interval-seconds`. A holder remains live through exactly two accepted heartbeat periods. RS uses the database clock to persist expiry and the CS takes its serving deadline from its own monotonic clock at request submission. Keep the database clock synchronized across primary changes.

A competing address must also observe the same incumbent session and renewal counter for **more than** two of the incumbent's accepted periods on one RS monotonic clock. A successful renewal restarts the wait. Each CS numbers its heartbeat submissions. An older heartbeat that arrives after an acknowledged period change cannot shorten or extend the newer lease. Switching to a different RS, restarting the observer or evicting a cached observation can add another two periods. Every conflicting sibling disk must satisfy this rule before a node can change IP. The RS releases its database transaction while the contender waits.

## Durable scope

`rs_nodes` serializes registration for one node. `rs_disks` stores permanent disk ownership, renewable sessions and a unique index on the advertised endpoint. `rs_attempts` keeps one receipt per successful new registration. Regular renewals update a disk row in place. Version 1 retains registration receipts so a delayed retry of a superseded attempt cannot reacquire the endpoint. The database holds membership per disk and registration history. Chunk contents and per-Chunk records stay outside this schema.

The integration suite runs independent RS processes on one real database, drops a successful registration response, races registrations, renews an incumbent during takeover, checks sibling fencing and restarts an RS. In a full SPDK build it also runs a real CS, takes down its preferred RS and verifies that the surviving RS renews its route and that the SDK can still read and write the CS. [Process test](../../tests/ut/run_rootserver.py)

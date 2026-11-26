# ChunkServer node identity, registration and heartbeats

This document retains the design and testing background of the single-process mock. The deployment of cross-process RS, persistent sessions, and address switching delays are subject to the [Current Implementation Documentation](../publish/rootserver.md).

Each host uses a persistent `node_id`, and each ChunkServer process manages a `disk_id`. RootServer resolves the current RPC address based on these two IDs. The heartbeat of MetaServer only carries a logical ID and registered sessions. The `unique_id` of a Chunk still identifies the Chunk instance on that disk.[Client Interface and Report Fields](../../include/kyte/chunkserver_membership.h)

## First startup and restart

| Location | Record and startup behavior |
|---|---|
| Host shared `--node-config-dir` | The default persistence directory is `/var/lib/kytestore`, and all CS processes use the same persistent directory. During the first startup, a 128-bit random ID is generated under the exclusive lock of `chunkserver.lock`. The `chunkserver.conf` file is atomically published, and the directory is synchronized. Other disks read the same ID. Back up this file during deployment. |
| Metadata Directory per Disk | `disk.conf` is a binary record with a version number and CRC32C. It contains the random disk ID, node ID, and a reserved upper bound for the write sequence number. During startup, the CRC and ownership are verified. If the disk is incorrect, the system exits and records the disk ID, the original node, and this node. If the identity file of an initialized disk is lost, the corresponding file needs to be restored. |
| SPDK AIO / NVMe | The same identity format is stored in the super spdk blob of SPDK blobstore. To access it, use the `spdk_bs_get_super` function. Then, verify the disk and node ID. The fixed entry point for this logic is managed by SPDK, which determines the physical location. The host metadata directory and data devices must be paired. The first formatting requires new devices and a new metadata directory. The upper limit of the write sequence number in SPDK is determined by the value in the super spdk blob. |

The host directory and disk metadata directory should be separated. The old disk identity records lack the node to which they belong, and mounting will be rejected. For the first deployment of this version, use new disks. Existing data must be retained on the original disks and migrated elsewhere. CSs on the same host use the same advertised IPv4 address, and each disk is bound to its own RPC port. Specifying port 0 will report the actual bound port to RootServer. When listening on `0.0.0.0`, it is necessary to explicitly specify `--advertise-address`. When it is necessary to restore the original address after a restart, a fixed port should be allocated to each process. [Identity Persistence](../../src/service/store_identity.cc) · [SPDK Mount Verification](../../src/chunkserver/spdk_chunk.cc)

## Registration arbitration

| CS reporting scenario | RootServer decision |
|---|---|
| New nodes or surviving nodes add another disk to the same IP | Register now. Each process only reports the disks it manages. The RootServer combines reports from all disks. A node is considered alive as long as any disk is still within its validity period. |
| The same disk is re-registered using the original IP and port | Immediately return a new session. Late renewals for old sessions are rejected. |
| Replace the disk. The new disk ID uses the original IP and port | New disks can be registered immediately. The original disks will be removed from the surviving disk list. The address query for the original disks returns `Unavailable`. For late-renewed old sessions, the response is `Conflict`. |
| Change the port for the same disk, or change the IP for the entire node | When the old address is still alive, return `Busy`, report the conflicting address, and `retry_after_us`. To change the IP address, wait for the last surviving disk on the old IP to expire. |
| The known disk is attempting to belong to another node | Return `Conflict`. Waiting or retrying cannot change the ownership of the disk. |

RootServer uses its own monotonous clock for timing purposes. The deadline is set at **The last successful reporting time at the old address + 2 × the heartbeat cycle at that time**. It’s necessary to wait until the deadline has passed before a new registration can take place. In the example, the old cycle duration is 60 seconds. The last heartbeat was at 12:00:00, and the device continues to wait until 12:02:00. Neither the retries nor the updated cycle duration will change the original deadline. [Arbitration Implementation](../../src/service/chunkserver_membership.cc)

## Heartbeats and service state

After the recovery is completed and the actual RPC port is obtained, the maintainer immediately wakes up `root_heartbeat`. After successful registration, `meta_heartbeat` is awakened immediately. The two subsequent tasks are scheduled independently. The Root heartbeat carries the node ID, disk list, announced IP, port, and period. The Meta heartbeat carries the node ID, disk ID, and Root session. During the registration wait period, the management port is available, and the data RPC returns `Unavailable`.

The default period is 60 seconds, with a range of 1–86400 seconds. To start, use `--heartbeat-interval-seconds` or `KYTE_HEARTBEAT_INTERVAL_SECONDS`. During operation, send `PUT /config` to the management port. The configuration, for example, can be `heartbeat_interval_seconds=15`. Two heartbeats are triggered subsequently. The period can only be extended after receiving confirmation from the Root. Shortening the period means tightening the local validity period from the moment the request is sent. Even if the response is lost, the old long validity period will not be continued.

Meta heartbeat failure is recorded separately. When the Root is temporarily unreachable, the CS continues to serve within the last valid period. After the period expires, new requests are rejected, and modifications that have not been executed after waiting for the write lock are abandoned. IO submissions to the device can still be completed. Heartbeat operations are performed during maintenance tasks, and the foreground uses local validity periods for judgment. Metrics can be viewed for completion counts, failure counts, recent status, and scheduling delays using `task="root_heartbeat"` and `task="meta_heartbeat"`. [Startup and Scheduling](../../src/service/chunkserver_host.cc) · [Data RPC Inspection](../../src/transport/photon_chunk_server.cc)

Both clients can inject data at present. The CSs started independently use mock data within their respective processes. The multi-CS arbitration test shares the same Root mock. Realistic cross-process registration and session management after the RootServer restarts are left for the access control layer to handle.[Arbitration and Disconnection Testing](../../tests/ut/membership_test.cc) · [Real process startup test](../../tests/ut/run_startup_process.py)

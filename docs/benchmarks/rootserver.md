# RootServer topology

Directory size and enumeration across synthetic disk populations. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 0dc0c5a working tree | [RootServer topology size at 100 PiB raw](#rootserver-topology-size) | 2026-11-24 |
| 4bf21c7 and 5744034 | [Fixed control frame encoding](#control-frame-encoding) | 2026-11-29 |

<a id="control-frame-encoding"></a>

## Fixed control frame encoding

On 2026-11-29 at 10:28 UTC+08, a pinned single-threaded C++ caller repeatedly encoded a disk directory entry or a successful catalog reply into a 384-byte frame. Clang 16, libc++ and Release static libraries ran on Linux x86-64 on a Xeon Platinum 8582C. The run measured CPU encoding time only. Seven paired rounds alternated the order of the binaries. Each process made two million calls with changing 64-bit IDs and consumed an output byte per call. A separate pass over 1,000 inputs hashed all 384 bytes of each frame and matched the hashes across versions. [Per-round results](samples/rootserver/control-frame-encoding.csv) · [Encoder](../../src/common/control_frame.cc)

| Median time per frame | 4bf21c7 | 5744034 | Reduction |
|---|---:|---:|---:|
| RS disk entry with two 32-byte IDs and an IPv4 endpoint | 235.58 ns | 44.33 ns | 81.2% |
| MS catalog reply with a two-word Blob ID | 207.91 ns | 41.53 ns | 80.0% |

The SHA-256 digests of the probe binaries were `1f8f26f248dab0b915610cc6941509f39ee842d5cf3014b457131758e752f35d` (baseline) and `59fda24c70118412950d552df0a3540abc4304d175debe0850c33acae9275255` (candidate). Network, database and storage time are outside this measurement.

<a id="rootserver-topology-size"></a>

## 0dc0c5a working tree · RootServer topology size at 100 PiB raw

Measured on 2026-11-24.

On November 24, 2026 at 19:53 Beijing time, a native RootServer Client enumerated a synthetic single-cluster directory over loopback TCP. An isolated MySQL 8.4.13 instance held the production RS schema on an ext4 virtual disk with 16 KiB InnoDB pages. The test used Linux x86-64, Clang 16.0.6, libc++ and jemalloc. The working tree was based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51` and included the uncommitted namespace discovery changes. The server binary's SHA-256 was `f21d42b1d1f8e8a34629cdceff0da2e195cea3814839f06f6588bfcc059ed7ac`. [Directory contract](../publish/rootserver.md) · [Root Client](../../src/client/root_client.cc)

The fixture rounded 100 PiB of raw capacity up to 14,074 disks of 8 decimal TB each. It assigned up to eight disks per node, giving 1,760 node IDs, plus three live MS endpoints. It bulk-inserted random 128-bit IDs into the RS schema, with one successful registration receipt per disk. The Client called `Discover`, then `ListDisks` with a limit of 64 and the previous page's last disk ID. It checked strict ID ordering, counted the distinct nodes and verified one route and session independently with `Resolve`. Membership stayed stable throughout the scan. The size figures below describe one full enumeration. [Schema](../../src/rootserver/mysql/schema.cc) · [Paging query](../../src/rootserver/mysql/store.cc)

| Measurement | Result |
|---|---:|
| Directory RPCs | 1 MS page + 220 disk pages |
| RS application bytes, requests and replies combined | 5,575,296 B |
| Application bytes for the MS directory alone | 1,920 B |
| Heap for the SDK directory snapshot layout with three IPv4 MS endpoints | 192 B |
| Heap for all disk routes in a growing `std::vector<LiveDisk>` | 2,923,968 B |
| Heap for the same routes after `shrink_to_fit()` | 2,661,824 B |

The byte count follows the current 384-byte frame format and the observed page counts. Each call has one request frame, one reply header and one additional frame per returned record. TCP/IP headers, connection setup and the separate validation lookup are outside the count. For a stable list with `n` entries, a 64-entry cursor scan reads `floor(n / 64) + 1` pages, including the final short or empty page. [Frame size](../../include/kyte/protocol/control_frame.h) · [Reply writer](../../src/rootserver/rootserver.cc)

The SDK currently retains the namespace, the MS addresses and a local expiry. The probe used the same snapshot layout and discovery call. Its shared allocation took 64 B and the address vector took 128 B. To model an optional full disk cache, the probe moved the actual decoded routes into one vector. Each `LiveDisk` occupied 88 B inline, with two additional 48 B allocations for the hexadecimal IDs. An IPv4 address fit inside its string object. The growing vector reached 16,384 slots. Heap figures cover the retained allocations measured with jemalloc, excluding the client, seeds, temporary pages, lookup indexes and process RSS. [SDK snapshot](../../src/sdk/blob_directory.h) · [Disk record](../../include/kyte/root/membership.h)

After `ANALYZE TABLE`, a fresh `INFORMATION_SCHEMA.TABLES` query with `information_schema_stats_expiry=0` reported the following byte counts. The final column uses each table's individual `.ibd` file length.

| Table | Data bytes | Secondary index bytes | Tablespace file bytes |
|---|---:|---:|---:|
| `rs_clusters` | 16,384 | 16,384 | 131,072 |
| `rs_nodes` | 163,840 | 0 | 245,760 |
| `rs_disks` | 3,686,400 | 3,178,496 | 14,680,064 |
| `rs_metaservers` | 16,384 | 0 | 114,688 |
| `rs_attempts` | 1,589,248 | 1,589,248 | 11,534,336 |
| **Total** | **5,472,256** | **4,784,128** | **26,705,920** |

Together the five tables occupied 26,718,208 bytes of filesystem blocks. MySQL redo, undo, binary logs and shared database files are outside this table measurement. Further successful registrations add receipt rows. Regular heartbeat renewals update the existing disk row. Production space therefore also depends on registration history and page occupancy. [Registration and renewal](../../src/rootserver/mysql/store.cc)

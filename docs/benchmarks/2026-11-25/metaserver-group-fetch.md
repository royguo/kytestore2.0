# MetaServer group-body fetch under concurrent isolation updates

Measured November 25, 2026, on the working tree based on `0dc0c5a` with MS record format 7. The comparison ran against a private loopback MySQL 8.4.13 InnoDB instance on local virtual block storage. Both paths used the same Clang 16 / libc++ Release build, production row codec and MySQL transaction implementation. The workload measures the group-body portion of a GetChunks page. SDK transport, mapping-key lookup and physical Chunk I/O are outside the timed section.

The fixture has 64 sealed EC UAW 8+3 groups with 14 units per group. Half have an isolation record. The first serialized group occupies 4,838 bytes. One reader requests all 64 group bodies in caller order and checks their effective slot masks. A second connection toggles the first group's isolation bit and sleeps 2 ms after each committed update. Each run has eight warmups and 128 timed reads. The table records the group-body SELECT count per read and changes to the private server's InnoDB row-lock wait counter during the entire run, including warmup.

| Round | Fetch | Group SELECTs per page | P50 ms | P99 ms | Writer commits | Row-lock waits |
|---|---|---:|---:|---:|---:|---:|
| 1 | Batch | 1 | 5.08 | 10.55 | 72 | 102 |
| 1 | Point | 64 | 12.54 | 28.76 | 136 | 268 |
| 2 | Point | 64 | 13.97 | 25.01 | 136 | 271 |
| 2 | Batch | 1 | 6.31 | 10.46 | 84 | 110 |
| 3 | Batch | 1 | 4.11 | 10.03 | 67 | 95 |
| 3 | Point | 64 | 13.86 | 25.96 | 137 | 271 |

A batch uses the existing primary key `(namespace_id, record_key)` and takes shared locks for the selected keys. The writer can still wait on a reader. Each run processed the same number of reads, so run duration and completed writer transactions varied. The wait counts include waits by both participants. These measurements do not estimate cluster-wide P99.

Build the `kyte_metaserver_mapping_probe` target with MySQL, Photon and `KYTE_BUILD_EXPERIMENTS=ON`. Configure an empty scratch MySQL database and run `kyte_metaserver_mapping_probe --compare-group-fetch`. [Experiment source](../../../tests/experiments/metaserver_mapping_probe.cc)

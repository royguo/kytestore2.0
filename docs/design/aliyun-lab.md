# Alibaba Cloud storage benchmarks

Use `init` to configure the Alibaba Cloud CLI profile. Use `bench` to select a preset, see the live CNY quote and approve a run. The default preset is `mini-cluster`.

```sh
python3 deploy/aliyun/lab.py init --region cn-hangzhou --zone cn-hangzhou-b
python3 deploy/aliyun/lab.py bench --describe
python3 deploy/aliyun/lab.py bench --mode single --describe
python3 deploy/aliyun/lab.py bench --mode single --preview --campaign single-regression --budget 12
python3 deploy/aliyun/lab.py bench --approve RUN_ID
```

## Deployment

| Preset | Hosts × SKU | vCPU / GiB per host | Sustained NIC | Services and data disk |
|---|---|---:|---:|---|
| mini-cluster | 8 × `ecs.i5.2xlarge` | 8 / 64 | 20 Gbit/s | One CS per host, 1,788 GiB local NVMe, 1 TiB image |
| mini-cluster | 4 × `ecs.c9ae.24xlarge` | 96 / 192 | 50 Gbit/s | Four SDKs per host |
| mini-cluster | 1 × `ecs.g8i.4xlarge` | 16 / 64 | 12 Gbit/s | RS, MS and PostgreSQL |
| single | 1 × `ecs.i4r.4xlarge` | 16 / 128 | 8 Gbit/s | One RS, MS, PostgreSQL, CS and SDK on the same host, 894 GiB local NVMe, 768 GiB image |

- Both presets use one preallocated `device.img` on ext4 per CS, the default SPDK AIO engine and a 40 GiB PL1 boot disk per host. PostgreSQL and its WAL use a 16 GiB tmpfs.
- Mini-cluster uses EC_UAW 4+2 with two redo Chunks and 512 KiB stripes. Single uses one replica and local TCP. Both use 64 MiB Chunks and 4 GiB Blobs.
- In Hangzhou the presets use zone B for mini-cluster and J for single. Set `bench --zone ZONE` to override either, or use a different zone in `init`. Both use the x86-64 Ubuntu image `ubuntu_24_04_x64_20G_alibase_20261123.vhd`. Preview checks image and SKU availability before quoting. Availability and actual pricing depend on the account and zone. [Local NVMe instance specifications](https://www.alibabacloud.com/help/en/ecs/user-guide/instance-families-with-local-ssds)

## Measurement

| Preset | Lanes per client host | I/O workers per SDK | Connections per SDK/disk | SPDK AIO completion | I/O depth per CS |
|---|---:|---:|---:|---|---:|
| single | 8 | 2 | 4 | eventfd | 32 |
| mini-cluster | 16 | 2 | 2 | polling | 32 |

Each lane issues one synchronous call at a time. The mini-cluster uses 64 application lanes across its four hosts. The CS I/O depth limits concurrent backend requests on each disk. Eventfd wakes the same CS owner thread when Linux AIO completes.

| Phase | SDK I/O | mini-cluster | single |
|---|---:|---:|---:|
| Client-to-CS TCP calibration | Four streams per target | 65 s | Omitted on local TCP |
| Sequential Append | 512 KiB | 300 s | 120 s |
| Random PRead, first pass | 4 KiB | 120 s | 120 s |
| Random PRead, second pass | 32 KiB | 120 s | 120 s |

- Publication completes before either read pass. Mini-cluster reads another client's closed Blobs. Single reads its own closed Blobs through a fresh SDK process. Each pass selects random offsets aligned to its own I/O size and validates every byte and the published EOF.
- The shared wall clock sets throughput. Histograms combine all participating SDKs. Each report includes logical GiB/s and calls/s, P50/P99, disk and NIC rates, disk queue depth, CPU-seconds per GiB, sampled memory and physical CS stage latency.
- Set `--lanes-per-client` (mini-cluster 4–128, single 1–128), `--sdk-workers` (1–64), `--connections-per-disk` (1–4), `--aio-completion poll|eventfd`, or `--io-depth` (1–256) before requesting a quote. The execution, receipt and generated report use the approved settings.
- Reports from complete runs go under `docs/benchmarks/<mode>/YYYY-MM-DD-HHMMSS-CST.md`. Override the destination with `--report-dir`. Private raw receipts stay in the controller state directory and in `oss://BUCKET/kytestore-lab/RUN_ID/result.json`. Compare matching receipts with `python3 deploy/aliyun/report.py BASELINE.json CURRENT.json`.
- To use the original single-host settings on the current revision, pass `--mode single --lanes-per-client 16 --sdk-workers 4 --connections-per-disk 2 --aio-completion poll --io-depth 32`. For the original binaries and controller, check out revision `29bcde5`. [Single-host NVMe results](../benchmarks/single/2026-12-05-114605-CST.md)
- The [December 5 historical report](../benchmarks/mini-cluster/2026-12-05-013753-CST.md) measured 512 KiB reads. To repeat that workload, use the controller at Git revision `14f2a6b` with `bench --ref d870f85`. The current controller always uses the sizes in the table above.

## Approval and cleanup

- The controller needs Git, Python 3.10+, the Alibaba Cloud CLI with ossutil and the build dependencies for the selected KyteStore revision. Use `--bundle PATH --ref REVISION` for a clean prebuilt server package. Keep the controller running through teardown.
- `--describe` works offline. Approval binds the account, preset, benchmark and price ceiling for 15 minutes. All phases fit in a 15-minute measurement budget. Each ECS instance also gets a 45-minute auto-release deadline. First-format registration can use the remaining setup time after reserving the measurement windows and collection margin. The controller releases instances after collecting the result and verifies the boot disks and private network have gone.
- Manage a run with `bench --status RUN_ID` or `bench --release RUN_ID`. Use the same profile, state directory and campaign key on retries. The defaults cap a round at CNY 52 and a campaign at CNY 100. An uncertain release retains the full reservation in the locked ledger.
- The CLI profile needs STS caller identity, resource-group access, ECS image/pricing/lifecycle calls, Cloud Assistant, ROS private networking and read/write access to an unversioned same-region OSS bucket. Set a private bucket with `init --bucket NAME` or let the controller create one. There is no public IP or NAT gateway.

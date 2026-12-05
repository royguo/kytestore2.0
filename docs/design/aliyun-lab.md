# Alibaba Cloud mini-cluster benchmark

Use `init` to configure a native Alibaba Cloud CLI profile and `bench` to display the topology and current CNY price. The default and only preset is `mini-cluster`. The baseline runs in Hangzhou B on the pinned Ubuntu 24.04 x86-64 image `ubuntu_24_04_x64_20G_alibase_20261123.vhd`. Preview requires that exact image to be available in the selected region.

```sh
python3 deploy/aliyun/lab.py init --region cn-hangzhou --zone cn-hangzhou-b
python3 deploy/aliyun/lab.py bench --describe
python3 deploy/aliyun/lab.py bench --ref d870f85a811a677c5f859b1b893af7e542bc4188
```

The last command quotes the server and SDK revision used in the [December 5 baseline](../benchmarks/mini-cluster/2026-12-05-013753-CST.md). Use `bench` without `--ref` to measure the current commit with the same preset. Interactive mode displays the live price and asks for confirmation before allocation.

The machine running the controller needs Git, Python 3.10+, the Alibaba Cloud CLI with ossutil, and the build dependencies for the chosen KyteStore revision. A clean server package built with `./build.sh` can be passed with `--bundle PATH --ref REVISION`. The controller builds the benchmark with the packaged SDK and its public headers. Keep the controller running through teardown. Use the same CLI account, state directory and campaign key for all retries.

```sh
python3 deploy/aliyun/lab.py bench --describe
python3 deploy/aliyun/lab.py bench --preview --campaign storage-regression --budget 52 --campaign-budget 100
python3 deploy/aliyun/lab.py bench --approve RUN_ID --bundle /path/to/server.tar.gz
python3 deploy/aliyun/lab.py bench --status RUN_ID
python3 deploy/aliyun/lab.py bench --release RUN_ID
```

`--describe` works offline. Preview quotes an image and each role against the account. Approval expires after 15 minutes and applies to that account, revision, workload and price ceiling. A round reserves its worst-case cost in a locked local ledger. The default per-round ceiling is CNY 52 and the campaign maximum is CNY 100. A run with uncertain allocation or release keeps the full reservation. Provider billing can settle after teardown. Campaign tracking is shared by processes using the same state directory on one controller.

| Role | Instances | Per instance | Placement |
|---|---:|---|---|
| Storage | 8 | i5.2xlarge, 8 vCPU, 64 GiB, 20 Gbit/s sustained | One CS and one 1 TiB SPDK-AIO image on an included 1,788 GiB NVMe |
| Load | 4 | c9ae.24xlarge, 96 vCPU, 192 GiB, 50 Gbit/s sustained | Four SDK instances and 16 independent writer or reader lanes per machine |
| Control | 1 | g8i.4xlarge, 16 vCPU, 64 GiB, 12 Gbit/s sustained | RS, MS and a temporary PostgreSQL primary, including its WAL, on 16 GiB of tmpfs |

The controller checks price before requesting paid instances. ECS accepts a single instance per SKU for its dry run. The actual allocation requires the full requested count for each role. Each paid request includes a 45-minute cloud-side auto-release deadline. The controller releases the machines as soon as receipts are collected, verifies boot disks and the private ROS network have gone, then retains the run receipt in private, same-region OSS. There is no public IP or NAT gateway. The provider publishes separate specifications for the included local SSD and the cloud boot volume. [Local disk performance](https://www.alibabacloud.com/help/en/ecs/user-guide/block-storage-performance)

The CLI profile needs STS caller identity, access to its resource group, ECS image and pricing queries, ECS instance creation/deletion, Cloud Assistant, a private VPC/security group/vSwitch through ROS, and read/write access to an unversioned regional OSS bucket. Supply an existing private bucket with `init --bucket NAME`, or let the controller create a dedicated private Standard bucket. The instances receive short-lived private download links. Keep access keys in the native CLI profile on the controller.

## Workload and evidence

1. Format the fresh AIO devices. Confirm the registered MS and eight independently placeable CS nodes before starting the shared measurement clock.
2. Measure client-to-CS TCP payload throughput with four streams per target. This is a directional network calibration.
3. Append full 512 KiB stripes for five minutes through the public SDK with EC_UAW 4+2, 64 MiB Chunks and 4 GiB Blobs. Rotate full Blobs and close writers. Each success must return the expected offset and length.
4. Read the published Blobs at random aligned 512 KiB offsets for five minutes from different client machines. Compare all published Blob lengths per writer with every acknowledged append, including late replies. Reconstruct the expected contents for the original Blob and page address and compare every byte. Repeat reads for 90 seconds on the same dataset.
5. Aggregate completed logical bytes over common wall time, per-operation latency distributions and per-role host counters. Late validated completions are stored separately in the receipt. Failed validation disqualifies the affected phase from a throughput baseline.

A completed round with TCP calibration and verified SDK phases produces a report at `docs/benchmarks/mini-cluster/YYYY-MM-DD-HHMMSS-CST.md`. Use `--report-dir` to change the destination. Raw JSON remains under `$XDG_STATE_HOME/kytestore/aliyun/runs/RUN_ID/` and `oss://BUCKET/kytestore-lab/RUN_ID/result.json`. Compare like revisions and workload settings. Host CPU, memory, NVMe queue depth, the CS owner thread and softirq on its pinned core, actual wire throughput and logical payload speed help distinguish software pressure from network saturation. The first and last CS also sample the local Prometheus stage counters twice in each SDK window. Reported means use differences in time and sample count. Failed runs keep their private receipts.

For a concurrency sweep on the same hardware, pass `--lanes-per-client N` when quoting. The default is 16 and the supported range is 4 to 128. Each reader or writer lane allows one outstanding synchronous Blob call. Save the complete receipt for each setting.

Compare two complete receipts from matching environments with the following command. It reports the change in logical throughput and P99 bound for each phase. An incomplete run or mismatched configuration is rejected.

```sh
python3 deploy/aliyun/report.py /path/to/baseline/result.json /path/to/current/result.json
```

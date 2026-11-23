# 后台巡检与前台 4 KiB IO 的竞争

北京时间 2026-11-21 00:16:02 至 00:23:23，在同一台主机先后测量了三个修订。每个修订都在同一进程内交替关闭和开启巡检，各做一组预热和五组正式对照，单次运行 4 秒。

## 环境与工作负载

分支 `feature/chunk-repair`。三个修订的工作区在测量时均为干净状态。Release 构建启用 Photon 和 SPDK，关闭覆盖率与故障注入。Intel Xeon Platinum 8582C，单 NUMA，32 vCPU。内核 `Linux-5.15.120.bsk.3-amd64-x86_64-with-glibc2.36`。服务 owner 绑 CPU 8，客户端允许运行于 CPU 10–15。

介质为 /data00 的 ext4 虚拟块设备 /dev/vdb。SPDK AIO 每个修订使用独立 256 MiB 镜像，测试启动时检查镜像写 FD 的 O_DIRECT 标志。32 MiB Sealed Chunk 作为冷数据。两条本地 TCP 连接分别对独立 Chunk 持续执行 4 KiB Read 和 Append，各 QD=1。读请求逐笔核对内容，计时后完整回读本轮已确认的追加数据。Append 以 IO 完成为确认点。关闭周期性 chunk_meta_checkpoint，metrics 每秒采样，RPC 超时 5 秒，修复共享预算 128 MiB/s，巡检配置为每 10 ms 最多 32 页。

## 结果

各列为五轮各自指标的中位数。P99 是客户端观测到的单次延迟，单位 ms。总 IOPS 为两个连接在本轮的成功操作数之和除以时长。每个修订只比较自己的一对开关结果。

| 巡检条件与源码 | 总 IOPS 关 → 开 | Read P99 关 → 开 | Append P99 关 → 开 | 前台负载中实际扫描 |
|---|---:|---:|---:|---:|
| 仅检查队列和准入余量 [`77668dd4`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/queue-headroom.json) | 2,847 → 3,074（+8.0%） | 1.311 → 1.473（+12.4%） | 1.332 → 1.478（+11.0%） | 11.37 MiB/s |
| 增加当前在途检查 [`f22d1741`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/instant-idle.json) | 3,109 → 2,896（-6.9%） | 1.325 → 1.474（+11.2%） | 1.287 → 1.487（+15.5%） | 9.53 MiB/s |
| 等待一个完整空闲周期 [`8d22d3e3`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/quiet-interval.json) | 3,191 → 3,194（+0.1%） | 1.281 → 1.361（+6.2%） | 1.280 → 1.296（+1.3%） | 0.00 MiB/s |

最终修订 `8d22d3e38d27a246a11a0df970c24039b5061c4a` 在开启巡检的五轮持续负载中共扫描 **0 页**，让出 **1,970 次**。停下前台负载后，2.001 秒内又扫描 5,824 页，折合 **11.37 MiB/s**。这里的吞吐包含数据页；头和 footer 检查另行计费。上一个空闲时刻仍可能接着到达新请求，已经提交的 IO 也会占用设备。该负载的五轮样本用于前后对照，不能承诺任意设备和负载下的尾延迟上界。

## 可复现记录

最终 Release Server SHA-256 为 `2e59026313d8822b1f3c2b1d0e86c3dfbb73a084f630b4148b464028fdbd9155`，Client 动态库为 `bb7dc986f4a3efb850641c2d257942a4f1e8b7b5b24fa813b2861cbba167249f`。每轮的操作数、实际耗时、P50、P99、最大值、版本、产物指纹及北京时间均可在上表原始 JSON 中复核。

运行以下命令时，RELEASE 指向相同提交的 Release 构建目录，DATA 指向 /data00 下的独立临时目录，OUT 指向尚不存在的报告目录。

```sh
taskset -c 8-15 python3 tests/benchmarks/run.py chunkserver --mode scrub \
  --backend spdk-aio --build-dir "$RELEASE" --data-dir "$DATA" \
  --warmup 1 --trials 5 --output "$OUT"
```

[UT 和双进程 Release 验收](../../../tests/chaos/results/2026-11-21-repair-scrub/acceptance.json) · [两轮 SPDK AIO 故障实验的命令与产物指纹](../../../tests/chaos/results/2026-11-21-repair-scrub/chaos-manifest.json)

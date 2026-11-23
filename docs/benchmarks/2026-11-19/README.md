# 2026-11-19 · 本地盘与 ChunkServer 开销

## fio 设备基线

北京时间 14:18:23 完成准备，三轮分别于 14:24:07、14:29:51、14:35:34 完成。工具为 **fio 3.33**，Linux `5.15.120.bsk.3-amd64`，CPU 20，`/data00` ext4、来宾 virtio 块设备 `/dev/vdb`。直接访问已写满并同步的 2 GiB 私有文件。每轮 65 个场景，每场预热 1 秒、测 4 秒，合计 195 个 job，全部成功。三轮 job 文件与时间戳见[原始 fio 归档](../../../tests/benchmarks/results/2026-11-19-local-fio/fio-raw.tar.gz)。

下表取 libaio + O_DIRECT、单 job、QD1 的顺序写，列值为各轮 fio 总延迟分位数的中位数。完整报告另有随机读写、QD32、O_DSYNC 和逐次 fdatasync 结果。

| IO 大小 | 写 P50（µs） | 写 P99（µs） |
|---|---:|---:|
| 4 KiB | 378.9 | 741.4 |
| 64 KiB | 610.3 | 946.2 |
| 1 MiB | 5,537.8 | 5,865.5 |

与 ChunkServer 比较时应对齐镜像位置、物理字节数、实际队列深度和同步方式。一次用户 Append 可能写多个物理页。这组数据给出当日本机 guest 存储栈的参考延迟。[完整报告](../../../tests/benchmarks/results/2026-11-19-local-fio/README.md) · [环境与参数](../../../tests/benchmarks/results/2026-11-19-local-fio/manifest.json) · [195 项逐轮数据](../../../tests/benchmarks/results/2026-11-19-local-fio/trials.csv)

## ChunkServer 专项

当日实验使用多个构建。记录了 Git 父提交的组以 `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` 和各自的未提交修改为基线。仅留存二进制指纹的组在表中单列。以下页大小、payload 和元数据格式均以当时参测版本为准。

| 场景 | 版本、负载与结果 | 原始记录 |
|---|---|---|
| 维护任务与前台混合读写 | 同一个 C Client，两个数据线程，16,360 B 的 PWrite/ReadInto 并行穿插 Create/Seal/Delete。调度改造对照每组 3 轮 × 8 秒，任务迁移对照每组 4 轮 × 10 秒。后者在 100 ms checkpoint 下的读 P99 为 1.686 → 1.908 ms | [调度器版本与计时](../../../tests/chaos/results/2026-11-19-maintenance-scheduler/summary.json) · [任务迁移版本与计时](../../../tests/chaos/results/2026-11-19-maintenance-jobs/summary.json) |
| checkpoint 和 journal 并发 | 分别测高频快照、前缀固定和后台合并。100 万条元数据的合并基准中，快照中位数 736.786 ms，捕获临界区 1 µs，405 笔重叠 journal 追加中有 404 笔在快照期间完成 | [快照开关与同盘对照](../../../tests/experiments/results/2026-11-19-chunk-meta-checkpoint.json) · [journal 前缀](../../../tests/experiments/results/2026-11-19-journal-prefix.json) · [并发切换、版本与样本](../../../tests/experiments/results/2026-11-19-journal-cutover.json) |
| 小写、尾页复用和首写成本 | 单笔物理跟踪服务 SHA-256 前缀 `a00abe3b675a`，每页有效载荷 4,090 B。当时格式下，热尾页上的 4 KiB Append 一次提交、镜像写 8,192 B，跨 cluster 的一次提交可拆成两次镜像写。尾页 A/B 另记逐轮时延、复制字节与首次写开销 | [系统调用跟踪](../../../tests/experiments/results/2026-11-19-small-write-io.json) · [尾页复用](../../../tests/experiments/results/2026-11-19-tail-cache.json) · [spdk blob 首写](../../../tests/experiments/results/2026-11-19-spdk-blob-writes.json) |
| 厚/薄分配与头页 | 128 MiB Chunk，3 轮，单 worker 每笔 65,440 B，首次触及新的 1 MiB cluster 时，厚/薄分配 P50 分别为 943.0 / 1,275.6 µs。另以单并发各创建 36 个 Chunk，Create P50 分别为 4.05 / 3.91 ms | [分配策略与产物](../../../tests/experiments/results/2026-11-19-thin-cluster-allocation.json) · [头页和 journal 实际 I/O](../../../tests/experiments/results/2026-11-19-chunk-header.json) |
| 恢复扫描 | 32 个 Chunk，厚薄各半，每批 64 页。实际扫描同样的 4,176 页，深度 1 / 8 / 32 对应耗时中位数 52.653 / 15.685 / 15.202 ms，服务指纹 `c3befe87a71e`。另对 128 MiB Chunk 的不同 EOF 和扫描方向做配对恢复 | [并行度与九次样本](../../../tests/experiments/results/2026-11-19-recovery-parallelism.json) · [恢复方向对照](../../../tests/experiments/results/2026-11-19-append-recovery.json) · [128 MiB 实测与 8 TB 容量外推](../../../tests/experiments/results/2026-11-19-128mib-recovery.json) |

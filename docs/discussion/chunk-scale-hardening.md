# ChunkServer 规模加固与下一阶段计划

更新：2026-11-17。此处将用户提到的 FB 按 FD（文件描述符）处理。
保持单 Chunk 单写、普通 Append 无逐写 WAL、best-effort 重启恢复。

## 本轮交付

| 任务 | 实现与语义 | 代价 / 范围 |
|---|---|---|
| 不保存 Trim 位图 | 删除 SPDK Trim xattr/bitmap；文件 punch-hole、SPDK write-zeroes；读废弃范围允许零或 CRC 错误 | SPDK 全零内部完整页错误不隔离整个 Chunk，也不触发全局过载退避；非零损坏和异常尾页仍隔离。Trim 不释放 thick spdk blob 的 cluster |
| Client 队列与内存 | 每 handle 同时受请求数与保守字节预算限制；覆盖准备、排队、执行以及完成待领取；Read 分配前先预留 | 默认 256 请求 / 256 MiB；每请求 8192 + 2×payload 字节，聚合不退还额度；不等于应用总 RSS 或多 handle 共享预算 |
| 空 Writable 恢复 | 文件及预分配 spdk blob 校验本代 EMPTY header；薄分配检查原生 header 和分配表 | 健康空预分配对象读取 1 页，薄分配读取 0 个数据页。首个预分配数据页在其他页之前持久化。[创建和首写实测](spdk-blob-writes.md) |
| FD / spdk blob 回收 | 共用有上限的句柄缓存与空闲 LRU，默认 256 个句柄。SPDK 枚举只保留 locator。 | 借出的句柄会被保护，缓存无可驱逐句柄时返回 Busy。SPDK 的不同 ID 可以并发创建、冷打开和驱逐，同一 ID 的冷读共享打开。 |
| Delete 重试 | 启动识别已有 tombstone 的残留对象，后台重试文件 unlink 或 spdk blob 删除及同步，成功后释放物理映射 | 单机在回收期间拒绝同 ID Create，回收后可显式新建。unknown orphan 和重复映射保留诊断证据 |

冷打开/淘汰、DMA 准备或首写标记失败，会保留原始错误码及内部“数据 IO 尚未开始”证据。
Read、尚未写出任何批次的 Append、尚未写 footer 的 Seal 可失败重试，不把目标 Chunk 误标 Broken。
实际缺失/损坏、数据 IO 失败或已经部分写出的 Append 仍沿用隔离规则。

**不能按“页有效/无效”直接二分尾部。** 内部 Trim、CRC 损坏、torn write 都会破坏单调性。
本轮选用可证明的空 spdk blob 快速路径；没有把检查首个零页当作整 Chunk 为空的证据。
首写多一次持久化屏障是明确的性能取舍，尤其要在真实 NVMe 上单独评估首写 P99。

当前 Blobstore type 为 `KyteChunkV4`，身份属性为 `kyte.chunk-header.v1`，数据页及 footer 为 format 4，journal 为 format 8，checkpoint 体为 format 7。[格式与恢复](lifecycle-recovery.md)

## 下一阶段（按顺序）

| 优先级 / 顺序 | 当前剩余问题 | 具体交付与验收 |
|---|---|---|
| P0 / 1，已实现 | 目录和 locator 共享默认 64 MiB 字节额度，统一记录数上限；Create 先准备目录；checkpoint 分批构建并校验后发布 | **元数据容量治理**：Quota / OOM 不进入损坏回退；无全量解码副本，维护缓冲预分配。实现和验收见 [专项记录](metadata-capacity.md) |
| 容量治理 | 物理回收后释放 Deleted 的目录名额，SPDK 后台对账发现孤儿、缺失与重复映射 | 对账结果保留供诊断。仍需上层提供归属证明及健康副本，再接入物理处置与数据修复 |
| P1 / 3 | 有写入历史的预分配 spdk blob 仍可能扫描大段空白；首次写屏障尚无真实设备数据 | **恢复与冷启动基准**：真实 AIO/NVMe 分开测 Create、首写、后续 Append、空/稀疏/满 Chunk 恢复；研究粗粒度已分配段或写入上界提示，任何提示失效必须回退，不能再引入逐 Append journal |
| P1 / 4 | 工作集超过句柄缓存容量时会频繁冷打开。SPDK 已移除不同 ID 的物理目录锁等待。文件后端采用平铺目录。此前元数据治理后的跨 Chunk 写吞吐下降 4.57%，仍待归因。 | 固定 CPU 拓扑与频率，区分 Client、目录更新、pin/LRU 和代码布局的成本。在 1 千和 10 万实际对象上测随机热度、混合读写和 4/64/256/4096 个句柄的缓存，观察 miss、eviction、Busy、FD、RSS 和 P99，再决定是否调整预取和目录分桶。[创建并发验收](../../tests/chaos/results/2026-11-18-blob-concurrency/summary.json) |
| P1 / 5 | SDK 多 handle 总内存、固定 fiber 栈、已返回结果不在单 handle 在途预算内；连接长时间空闲/设备永不完成也有退出边界 | **进程资源与长稳**：可选共享 Client 预算、固定运行时成本披露；连接 idle/request deadline 分离与安全重连（禁止重放不确定修改）；挂死设备停止准入、诊断和退出策略；cgroup 限制下长稳与混沌 |
| P2 / 6 | 4096 物理页中只有 4090 payload，页封装和解包仍复制，页 CRC 未绑定 chunk/page identity | **layout 实验**：对比完整 4 KiB payload + 分组 checksum/identity 元数据、当前布局；同时测 CPU、IO 放大、小尾页、恢复与 Trim，只有证明净收益才升级格式。全链路 zero-copy 仍不能宣称已完成 |

本轮测试和性能证据见 [验收记录](../../tests/ut/results/2026-11-17-scale/README.md)。
Debug 43/43、Release 40/40、最小构建 10/10、独立安装消费者 1/1；生产行覆盖率 94.52%。
SPDK malloc 默认缓存跨 Chunk 吞吐接近基线，小缓存强制淘汰有明确开销；聚合写短跑回退未稳定复现，
单 Chunk 读仍有小幅回退。完整数据见 [性能复测](../../tests/benchmarks/results/2026-11-17-scale/README.md)。
句柄数量有界不意味着百万实际 Chunk 已经过压测。以上是规模加固前一轮基线；
元数据治理结果见 [专项记录](metadata-capacity.md)，下一项优先处理 P0 / 2 的可审计回收。

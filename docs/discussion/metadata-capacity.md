# ChunkServer 元数据容量治理

2026-11-17，规模加固计划第一项。目标是在海量 Chunk 下明确拒绝新增元数据，控制恢复峰值，
并让已经存在的 Chunk 继续服务。保持单 Chunk 单写、普通 Append 无 WAL、best-effort 恢复。

## 背景与实现边界

权威目录 `MemoryLocalKV` 保存已发布的 Chunk 和尚待回收的 Deleted 记录。
SPDK 的物理 locator 随实际映射数量增长，删除并 flush 成功后释放该 locator。
并发创建只在 locator 上保存一个瞬态指针，等待队列放在执行元数据操作的 owner 协程栈上。
空闲 spdk blob 无需分配互斥锁或等待队列。创建时先计入 locator 和句柄额度，原生创建失败后释放未使用的预约。
Deleted 记录在物理回收和目录释放之间保留原 Delete chunk_journal_sn。同 ID 的显式 Create 与后台释放在 owner 上互斥。
此前 `chunk_meta_checkpoint` 加载还保留完整解码 vector，再复制进目录；
写入端没有与读取端一致的记录数限制。

本轮沿用 unordered_map + deque 目录、SPDK map 和现有进程分配器。新增一个 owner 线程内的
`MetadataBudget` 和轻量 STL allocator，没有引入数据库、通用缓存框架或另一套 slab。
共享模型仍在 `chunk_types.h`，容量选项在 `chunkserver_options.h`，计费与统计在
`metadata_budget.h`；工具函数放到类中，没有新增匿名 namespace。
目录方法集中在 `src/chunkserver/local_kv.cc`，IO 和生命周期实现在 `local_chunk.cc`，
仍使用同一个 LocalKV 接口，没有增加运行时转发层。

## 额度及错误语义

| 项目 | 规则 |
|---|---|
| 记录上限 | `--metadata-max-records`，默认及最大值 10000000，最小 1 |
| 字节上限 | `--metadata-memory-mib`，默认 64 MiB，最小 1 MiB；启动内存规划单独包含此项 |
| 记录计数 | 权威目录和物理 locator **各自**不得超过记录上限；不是两者相加；Preparing 和尚待释放的 Deleted 都占名额 |
| 字节计数 | 权威目录与 locator **共享**字节额度；覆盖节点、hash bucket、deque block / 索引及扩容时旧新空间的重叠，按分配器实际可用大小计费 |
| 配额拒绝 | `MetadataLimitExceeded` / C `KYTESTORE_METADATA_LIMIT_EXCEEDED` / 31；不触发全局服务故障退避，不标记 Broken |
| 进程预算耗尽 | 仍为 `OutOfMemory` / 28；与局部元数据额度不足区分 |
| 热路径 | 已有记录的 Get / Put 不扩容、不申请元数据额度；仅状态真正切换时更新分类计数 |

10M 是当前实现的记录数硬上界，**不是默认 64 MiB 能容纳 10M Chunk 的承诺**。
先触及记录数或字节数任一上限即拒绝新增；SPDK locator、Deleted、扩容峰值也会占空间。
调整后必须重启；如果配置低于已有数据需求，恢复明确失败，不能跳过新快照来伪装成功。

这些分配仍通过普通 new/delete，由原进程总预算计费一次；MetadataBudget 是子额度，
没有再次把同一批字节加入总预算。暂时分配后才发现 allocator size class 超额时立即释放。
指标表示受管活跃分配，不是 RSS；SPDK 内部 C malloc、jemalloc 保留页、内核资源仍有原先的边界。

## Create 与回滚

1. 新 ID 的 `PrepareCreate` 在物理 Create 和 journal 之前分配目录索引及槽位，version=0 表示未发布。
   已回收的同 ID 直接使用原槽位，在新的 Create 日志同步前，`chunk_meta_checkpoint` 仍可看到旧 Deleted 状态。
2. 创建 spdk blob 前准备 locator；额度不足时不创建新物理对象。
3. 物理创建、生命周期落盘成功后，Put 只写入已准备槽位，不再为目录发布分配内存。
4. 失败时撤销目录预留，空槽进入空闲链表供后续 Create 复用。链接复用未发布记录的 ID 字段，
   不增加每条 KVRecord 的大小。快照跳过未发布槽位，Get 返回 Busy。

后台每五秒检查已确认物理回收的 tombstone。现有 journal 同步释放记录后，目录把槽位和记录名额交还给后续 Create。取消的预留和已释放的 tombstone 共用空闲链表，deque 的高水位空间受字节额度约束并可再次使用。物理 Create 中途失败留下的孤儿 spdk blob，只有在身份匹配、无目录引用且全部已分配范围验证为空时才可自动回收。其他对象保留供排查。[回收条件](lifecycle-recovery.md#replica-publication-and-isolation)
记录名额用尽时，已有 Chunk 的读写、Seal、Delete 和 `chunk_meta_checkpoint` 仍可进行。这些操作仍受进程总预算和 IO 状态约束。

## `chunk_meta_checkpoint` / journal 恢复

- `chunk_meta_checkpoint` 每批读取 256 条记录，每条 64 字节，共 16 KiB 编码缓冲。边解码边建立尚未对外服务的候选目录。
  不再保留全量解码 vector，也不再为了查重复制并排序全部记录；插入时检查重复 ID。
- 校验头、记录、chunk_journal_sn、完整文件 CRC、footer、EOF 和 journal anchor 后，交换容器发布目录，
  不复制全量记录。失败销毁候选目录，输出目录和 ChunkMetaCheckpointInfo 保持不变。
- Create、`chunk_meta_checkpoint` write/load、journal replay 使用同一记录上限；目录分配均经过同一字节额度。
  只有 Corruption / NotFound 可以进入已有旧快照回退链；配额、OOM、IO 错误直接终止启动。
- journal 按有界批次回放。目录回放、资源或持久化故障会中止启动。单 Chunk 的恢复读重试耗尽后，将 Broken 和原目标状态同步到 journal，其他 Chunk 可以上线。后台分批检查现有目录槽，每盘同时复查一个对象。
- `chunk_meta_checkpoint` worker 在开始服务前准备最多 65536 条记录及编码缓冲，重复使用。编码缓冲为 64 KiB，增量最多占 `min(4 MiB, metadata 字节上限)` 的记录空间。工作空间计入进程预算和已有 working headroom。
  旧目录按序流式读取，owner 仅按批为同一 Writable 生命周期补采长度。

此处“有界恢复”指额外解码空间固定；最终权威目录仍与记录数成正比，并受额度限制。
当前快照体、恢复 head、journal 和 RPC 版本分别为 12、1、12 和 8。journal 的释放记录关联原 Delete chunk_journal_sn。快照和 journal 持久化生命周期阶段、健康状态和复查标志，后台据此确定复查目标。[恢复契约](lifecycle-recovery.md)

## 观测与验收

周期 `metrics_metadata` 汇总 records、preparing、locators、bytes、peak、limits、rejected 和各状态的记录数。
OpenMetrics / Remote Write 提供同源指标，不按 Chunk ID 建立高基数标签。见
[metrics](chunkserver-metrics.md)。

验收覆盖额度拒绝先于物理 Create、目录无分配发布、失败槽位复用、Deleted 占额度、原始 OOM、
`chunk_meta_checkpoint` 损坏不留下部分目录、降低限额不能错误回退旧快照、journal-only 回放拒绝、
SPDK AIO 枚举配额失败的迭代句柄清理，以及达到上限后已有数据继续读写和轮转。

`metadata_bench write|load DIRECTORY RECORDS` 将构造/落盘和加载分成独立进程，逐条校验结果。
10万 / 100万记录实验记录元数据常驻/峰值、受管内存峰值、RSS、加载时间和文件大小；
它只测元数据，不代表同等数量的物理文件/spdk blob 已验收。
结果见 [验收记录](../../tests/ut/results/2026-11-17-metadata/README.md) 与
[性能记录](../../tests/benchmarks/results/2026-11-17-metadata/README.md)。

## 下一项

性能上先完成跨 Chunk 写的稳态归因：最终五轮短跑中吞吐下降 4.57%，采样的 Chunk / IO 阶段
没有显示足以解释该差异的变化，不能宣称无回退。细节和各轮对照见性能记录。

上层负责全局 ID 分配。释放完成后，旧 ID 的 GetInfo、Read 和重复 Delete 均返回 NotFound，重新 Create 建立空的 Writable Chunk。重启通过已发布快照、桥接 journal 与活动后缀重放相同结果。SPDK 启动时发现无法解码的物理映射时，仅凭 locator 缺失无法证明旧对象已经回收，相应 tombstone 等待运维修复。
随后按 [后续计划](chunk-scale-hardening.md) 做真实设备首写/恢复与海量活动 Chunk 测试。

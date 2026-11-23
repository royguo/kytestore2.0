# 单机 ChunkServer 与参考设计对照

2026-11-23，审议 `main@4b295dbd` 及工作区中针对迟到 Append 的 SDK 回归测试。范围是一进程一盘、上层指定 Chunk ID、普通 Append 在本地 direct I/O 完成后应答。对照追加式存储的生命周期、重启恢复、后台修复和运维能力清单，按 KyteStore 的公开接口及磁盘契约验收。

**首轮结论**　已知 Chunk 的读写、生命周期和修复接口可以支撑分布式联调，也可以固定为常规读写性能优化的基线。生产部署前还需验收后台修复在支持的限速范围内能够完成，以及接近满盘时能够保留恢复空间。控制面要对实际副本做对账，还缺一个盘级枚举接口。

## 已核实的单机能力

| 领域 | 实现与验证 |
|---|---|
| 创建与身份 | Create 接受容量和预分配策略。已占用的 ID 返回 `AlreadyExists`，待回收实例可能返回 `Busy`。连接绑定目标 node、disk，变更操作校验本地 UID。普通 Read 按逻辑 ID 读取当前实例。旧 UID 对相同 EOF 发起 Append 也会得到 `Conflict`；上层能从回执取得实际 UID、EOF、node 和 disk，再决断是否重试。[SDK 测试](../../tests/ut/sdk_test.cc) · [公开接口](../publish/sdk.md) |
| 读写与封存 | Append 要求 `expect_offset`；当前 UID 上的 offset 偏差返回 `OffsetMismatch`。执行结果未知独立返回 `OutcomeUnknown`。Read 校验请求范围和页 CRC。Seal 按 UID 和权威 revision、size、time 执行，过长可封存前缀，过短持久化缺尾并返回 `SealNeedsRepair`。[本地读写](../../src/chunkserver/local_chunk.cc) · [封存协议](../publish/sdk.md) |
| 恢复、删除与回收 | 启动从 chunk meta checkpoint 和连续的 chunk op journal 重建目录，Writable 从可信 EOF 边界向后检查，Sealed 校验 footer。单个 Chunk 的恢复 I/O 有时间与重试上界，可保留已验证前缀并继续加载其他 Chunk。删除先持久化逻辑删除，后台确认 spdk blob 释放后再记物理删除、释放名额。此次混沌覆盖了恢复 I/O 挂起、checkpoint 发布中断、删除回执丢失和重建后的迟到操作。[恢复](../../src/chunkserver/chunk_recovery.cc) · [磁盘与回收协议](../publish/chunk-layout.md) |
| 标坏与跨节点修复原语 | 本地损坏证据包含原因和有界页范围。未封存且没有权威封存决定时，CRC 错误隔离写入，仍可读出校验通过的范围。具备封存决定后可修页、补尾或整块替换；完全缺失的副本可按上层命令安装。源端支持固定 Sealed 实例并分段校验读取，副本复制及 EC(6,3) 重建已有测试。整块替换校验并发布后才切换实例。提供正确的拓扑、分片及已丢弃区间属于上层的职责。[损坏结构](../../include/kyte/chunk_types.h) · [修复协议](../publish/replica-repair.md) |
| 过载与观测 | 前台准入、队列、内存与 DMA 有预算，后台任务通过 maintainer 调度。修复与供源读取独立于前台请求配额，仍共享磁盘、CPU 和后台带宽。此次覆盖 CPU 压力、IO hang、慢写并发、队列超时和请求 trace。全部设备槽耗尽时仍会影响可用性。[任务接线](../../src/service/chunkserver_host.cc) · [指标](../../src/service/metrics_encoder.cc) |

对整副本和 EC 分片，KyteStore 可以把明确的坏页范围持久化，超出可表示的范围后转为整块修复。SDK 持有写游标并决断不确定回执。删除采用两阶段 journal，重启后可接续物理回收。[坏页范围](../../include/kyte/chunk_types.h) · [修复选择](../../src/chunkserver/chunk_scrubber.cc) · [删除协议](../publish/chunk-layout.md)

## 首轮评估及验收条件

| 优先级与适用阶段 | 场景与影响 | 最小改动及验收 |
|---|---|---|
| P1，自动修复 | 自动任务沿用 300 秒的请求总时限。同一进程带宽额度累计计算接收、写盘、回读校验。一个缺少近 128 MiB 的普通副本，仅这三项就约 384 MiB。在允许的 1 MiB/s 配置下，一轮无法完成。下轮仍从已发布的前缀开始。[自动任务](../../src/chunkserver/chunk_scrubber.cc) · [默认时限](../../include/kytestore/client/types.h) · [带宽计费](../../src/chunkserver/chunk_repair.cc) | 后台任务按剩余工作量、修复类型和限速设置时间预算。保持单次设备、网络和连续无进展的超时。显式 RPC 保留调用方的总时限。验收应包含 128 MiB 低速补尾、工作中动态降速、有进展的重建和真正无进展的源。 |
| P1，生产容量 | 数据盘实满时，整块替换需要给新 spdk blob 分配空间，旧实例仍占用空间。实测 64 MiB 镜像上替换 4 MiB 副本收到 `NoSpace`，旧 UID、旧数据和旁路 Chunk 均保持可用。删除填充数据并完成回收后，替换成功，新实例 4 MiB 全量比对一致。[物理占用](../../src/chunkserver/spdk_chunk.cc) · [替换顺序](../../src/chunkserver/chunk_repair.cc) | 分开设置新建/增长的准入水位和维护空间，为数据盘保留完成一次目标规模替换的余量；另检查 journal/checkpoint 目录所在文件系统的余额。满盘时仍能封存、删除、回收和重启是验收项。 |
| P1，分布式副本对账 | 盘级对账需要已知 ID 的点查和盘上实际副本的枚举。当前能按已知 ID 查询健康、损坏和本地 UID，能执行缺副本安装，但心跳和内部 RPC 都无法分页列出本盘实际持有的副本。MS 单凭这些接口无法发现其预期列表之外的副本。[RPC 操作表](../../include/kytestore/protocol/chunk_rpc.h) · [心跳接口](../../include/kyte/chunkserver_membership.h) | 为内部 Client 增加只读、限量分页的 `ListReplicas`，携带盘身份、游标有效范围和副本状态。MS 比对期望集合并下发修复命令。并发创建、删除和进程重启时，能够明确重扫或补齐变更。 |
| P2，巡检覆盖 | 页扫描游标只在内存中。默认每 10 ms 至多处理 8 个 4 KiB 数据页。仅算页数据，上限约 3.125 MiB/s；扫满 8 TB 十进制数据至少约 28.3 天，实际还需查头尾和处理修复。重启会重新开始，累计页数难以说明某一盘尾已被完整检查。[巡检实现](../../src/chunkserver/chunk_scrubber.cc) · [参数](../../include/kyte/chunkserver_options.h) · [已有指标](../../src/service/metrics_encoder.cc) | 暴露最近一次完整巡检的时间和进度，按要求的覆盖周期调节现有限速。需要跨重启保证覆盖时，保存低频粗粒度游标。 |
| P2，SDK 契约 | 当前 V7 的 4096 B 物理页有 4082 B 用户数据。实测对已封存 Chunk 调用 `Trim(0,4096)` 得 `InvalidArgument`，`Trim(0,4082)` 成功且相邻页内容一致。公开 SDK 没有提供可查询的 Trim 粒度。另有 C 和内部 Client 可指定 EC 类型/分片，公开 C++ Create 只提供容量和预分配，公开 GetInfo 也缺副本类型/分片号。[Trim 校验](../../src/chunkserver/local_chunk.cc) · [C++ 选项](../../include/kytestore/chunk_options.h) · [内部描述符](../../include/kytestore/client/types.h) | 公开逻辑 Trim 粒度和保留最后一页的规则。放置层走内部 Client 时，用 `GetReplicaInfo` 核对 `AlreadyExists` 的对象；若统一改走公开 C++ 接口，再补齐 profile。 |

## 验证范围

Clang/libc++ Release 单测 50 组全部通过。SPDK AIO 完整混沌矩阵 seed `23189` 运行 332.069 秒，59 类场景、120 条观测全部通过；9 次随机进程崩溃观测中，已确认写入合计丢失 0 字节。定向实验另用独立的生产 CS 进程、磁盘镜像与 mock 拓扑。[验收摘要](../../tests/chaos/results/2026-11-23-reference-review/acceptance.json) · [原始结果和复现脚本](../../tests/chaos/results/2026-11-23-reference-review/evidence.tar.xz)

在 128 MiB 补尾实验中，目标只持有 8 KiB 的正确前缀。设为 1 MiB/s 后，第 300.49 秒观测到自动修复返回 `DeadlineExceeded`；当时仍只能读到原来的 8 KiB，字节完全一致。动态恢复默认 128 MiB/s 后，同一目标在 5.72 秒内自动修复成功并完成全部 128 MiB 的逐字节比对。该时间包含等待调度、状态轮询及客户端读回验证。[定向实验结果](../../tests/chaos/results/2026-11-23-reference-review/acceptance.json)

底层是 `/data00` 的 ext4/virtio 设备。真实 NVMe 控制器复位、整机断电、以及 8 TB 目标占用率下约六万个 128 MiB Chunk 的冷启动仍须单独验收。Blob 写入多数派、EC 组成员、权威封存决策和副本放置由 SDK/MS 负责。普通 Append 的本地 direct I/O 完成语义继续适用，Seal 与生命周期 journal 有各自的持久化边界。[发布的磁盘协议](../publish/chunk-layout.md)

## 后续落实

本次审议后，maintainer 自动修复已取消整任务时限，数据盘前台写入已接入默认 90% 的物理容量水位。显式 Repair RPC 保留调用方的总时限。元数据目录独占文件系统时，该文件系统的剩余空间仍需单独监控。[修复调度](../publish/replica-repair.md#maintenance-scheduling-and-resource-limits) · [磁盘水位](../publish/chunk-layout.md#deletion-and-disk-space) · [改动后验收](../../tests/chaos/results/2026-11-23-maintenance-capacity/acceptance.json)

## 水位上线后的复查

本轮用两个供源进程和一个修复目标，各自挂载独立的 64 MiB SPDK AIO 镜像。目标及健康备源使用生产二进制，模拟供源持续繁忙的进程使用同源码的故障注入构建。两个实验显现的是坏副本长期不能自动恢复，均保住了原先可读的字节。前台接口和磁盘布局可以用于分布式联调。[构建指纹及逐项结果](../../tests/chaos/results/2026-11-23-repair-fallback/observations.json)

| 阶段 | 已确认的行为 | 建议与验收 |
|---|---|---|
| 自动修复上线前，处理源端读失败 | 首选副本能正常打开 Sealed 视图，但在读取数据页时连续返回 `Busy`。备源能完整读出相同数据。目标连续三轮选回首选副本，原有 4,082 B 前缀仍然可读。停止首选进程后，同一拓扑上的自动修复改用备源，32,733 B 全量比对通过。[选源及窗口读](../../src/chunkserver/chunk_repair.cc) | 最小改动是记住本轮失败的源，下次从同一权威版本的其他候选开始。只对源端错误轮换，仍需验证源身份和封存描述。镜像可从重试失败窗口开始优化；EC 更换分片组合时重新计算整个窗口。 |
| 自动修复上线前，处理坏页与 Trim 的交集 | 目标有一个 CRC 错页，权威封存拓扑已将该页列为 discarded。巡检三轮选择原位修页，三轮都因范围相交返回 `Conflict`。显式整块替换成功，保留的 28,651 B 全量比对通过，丢弃区间符合 Trim 读取契约。[巡检选择](../../src/chunkserver/chunk_scrubber.cc) · [范围检查](../../src/chunkserver/chunk_repair.cc) | 已验证权威拓扑后，自动选择已有的整块替换并保留已丢弃区间。过期拓扑或不同的封存决定仍应返回冲突。这样无需本地 Trim 位图，也不用改前台读写。 |
| 控制面对账前，补盘级清单 | 心跳按盘报告身份，内部协议支持已知 ID 的 `ReplicaInfo` 和缺副本安装。MetaServer 还无法从 CS 分页取得本盘实际持有的集合。[协议操作](../../include/kytestore/protocol/chunk_rpc.h) · [心跳](../../include/kyte/chunkserver_membership.h) | 提供有界分页的内部 `ListReplicas`，按盘身份和扫描轮次返回 ID、UID、健康状态、EOF 与生命周期序号。并发删除重建和中断续扫列入验收。 |
| 生产运行前，保护元数据文件系统余量 | 数据水位读取 spdk blobstore 的空闲簇。journal 轮转和 checkpoint 创建临时文件会在元数据文件系统申请空间。journal 写入失败会隔离后续生命周期操作。[journal](../../src/chunkserver/chunk_journal.cc) · [checkpoint](../../src/chunkserver/photon_chunk_meta_checkpoint.cc) | 后台采样该文件系统的可用字节并告警，为日志和 checkpoint 保留可设置的字节余量。用数据盘尚空、元数据卷接近满的场景验证回收与重启。 |

长期运维还需要观测上次完整巡检结束时间，及重启后扫描覆盖的进度。设备级验收包括原生 NVMe 控制器复位、整机断电和目标占用率下的冷启动。本轮实验覆盖进程和软件 I/O 故障。[巡检游标](../../include/kyte/chunk_scrubber.h) · [前期验收范围](../../tests/chaos/results/2026-11-23-main-readiness/acceptance.json)

首项换源随后已实现。生产构建的目标盘面对持续返回 `Busy` 的在线源，镜像修复换源一次，EC 修复换源两次，两者重启后均逐字节验证了 32,733 B。剩余 EC 分片不足时，安装返回错误，重启后目标仍未发布。[修复契约](../publish/replica-repair.md#retrying-a-repair) · [SPDK AIO 回归](../../tests/chaos/replica_faults.py) · [构建及两组混沌测试记录](../../tests/chaos/results/2026-11-23-repair-source-reselection/observations.json)

### 坏页与权威 Trim 的交集

这里有两个独立事实。目标 CS 的损坏记录说明某页在本盘未通过 CRC。权威拓扑的 `discarded` 说明上层对这个封存版本已放弃相应的逻辑范围。不同副本执行物理 Trim 的时间可以不同。正常 Trim 后读到全零的 Sealed 内部页，本次读可返回 `CrcFailed`，前台读不会因此新增损坏记录，巡检也会跳过该页。复现中的目标页仍含非零坏数据，触发了真实的损坏登记。仅凭一次读错误，CS 无法推断上层放弃过哪些数据。[本地读取](../../src/chunkserver/local_chunk.cc) · [巡检](../../src/chunkserver/chunk_scrubber.cc) · [权威范围定义](../../include/kyte/repair_client.h)

复现中 Chunk 的 EOF 为 32,733 B。每个 4 KiB 物理数据页有 4,082 B 用户数据。从零开始编号的第 2 页对应逻辑区间 `[8164, 12246)`。源已经 Trim 了它，权威范围为 `{first=2,count=1}`，目标盘上这页尚有损坏的旧字节。读触发 CRC 错误并登记这一页，巡检据此选择 `Pages`。修页检查发现它与权威丢弃范围相交，返回 `Conflict`。连续三轮得到相同结果，Chunk 保持只读损坏状态。换源也无法赋予这些旧字节新的有效性。[原始实验记录](../../tests/chaos/results/2026-11-23-repair-fallback/observations.json)

建议让自动巡检在确认同一封存决定及丢弃清单后，遇到交集时改用已有的 `WholeChunk`。新 spdk blob 的这些页保持全零，修复只复制其余页，读回校验有效数据和丢弃区间，再次核对权威决定，最后发布并回收旧对象。显式整块替换已验证保留区间的 28,651 B 全部一致，丢弃区间读取返回 `CrcFailed`，EOF 保持 32,733 B。该自动选择仍待决策，显式 `Pages` 的范围契约保持严格。[整块修复](../../src/chunkserver/chunk_repair.cc) · [巡检选择](../../src/chunkserver/chunk_scrubber.cc)

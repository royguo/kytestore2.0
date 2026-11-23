# 单机 ChunkServer 可靠性审查与 AIO 混沌测试

2026-11-18；审查基线为 `main@09ffb3f56b1cdcbf1b39db9eea8cbad06da779a0`。
本次先用该版本的生产二进制复现，再修改实现并验证。源码、二进制与结果见
[验证证据](../../tests/chaos/results/2026-11-18/README.md)。

2026-11-20 的 [Append 重试与状态查询复核](append-retry-and-journal-status.md) 记录了真实盘满和生命周期 journal 单次 I/O 失败的结果。

原实现中可复现的静默错误已修复。初次混沌测试还复现了慢请求引发全局 Busy、停机挂起和同步 flush 阻塞 owner。
切换为固定 QPS 后，慢写在途时已验证其他 Chunk 的完整页读写。单笔 IO 永不完成时也已验证其他 Chunk 的完整页读。
Linux AIO flush 现已移到原 owner 的原生完成队列。写锁与 IO 槽过期可在首笔数据 IO 前拒绝，普通 IO 错误保留旧数据的可用性。已交付外部限时停止入口，持续硬件故障下的设备隔离与自动恢复仍待验证。[本轮复测](../../tests/chaos/results/2026-11-18-native-flush/README.md)

## 2026-11-20 副本修复与删除重试

| 门禁 | 注入或输入 | 结果 |
|---|---|---|
| 同 ID 重建期间删除，已修复 | Delete 后立即 Create 同一 ID，Create journal 记录已写入，但同步报错。此时按旧目录重试 Delete。 | 修正前 Delete 返回成功并销毁新对象，重启新 Chunk 为 BrokenNotAvailable。现在盘级隔离下 Delete 返回 JournalUnavailable，旧读者排空期间也会复查。重启再按 journal 的结果处理新旧实例。 |
| 旧 spdk blob 回收，已修复 | 整块替换发布后，原生物理删除成功，后续设备 flush 报 EIO。 | 修正前两个活跃对象占三个定位记录，后续同 ID 回收受阻。现在复查实例后单独重试屏障，原进程释放名额，重新创建并重启读回。 |
| EC 自动修复发布，待解决 | 提供六个可读、已封存的源分片，其中一个分片的一页来自不同条带版本，长度、封存时间及本地页 CRC 均有效。 | Release 返回 Install 成功。强杀重启后目标 24,511 字节中有 4,064 字节与独立基准不同。同代对照全量相符。建议 MetaServer 提供不可变条带版本和目标分片的权威摘要，在目标的完整回读及发布 journal 之间比对。 |

EC 反例的输入经正常 RPC 写入，测试会因目标返回成功且数据错误而退出 1。投放自动修复前应让该回归通过。单机 IO 完成、页 CRC、可读边界和本地 journal 的恢复门禁继续独立运行。[Release 反例](../../tests/chaos/results/2026-11-20-replica-soak/ec-authority.json) · [混沌、超时现场与回归报告](../benchmarks/2026-11-20/replica-soak.md)

## Create 已创建物理对象，目录尚未提交

2026-11-20 在独立的 `/data00` SPDK AIO 镜像上复现。先正常创建一个 Chunk，再对另一个 ID 的 Create 注入一次 `journal.write` 错误。第二个 Chunk 的 spdk blob、映射和 header 已落盘，Create 返回 `IoError`。强杀并重启进程后，`GetInfo` 返回 `NotFound`，同 ID 再次 Create 却返回 `AlreadyExists`。该 ID 占用物理空间，调用方无法通过正常 Create 或 Delete 解除占用。[故障回执](../../tests/chaos/results/2026-11-20-replica-repair/logical-repair-lifecycle.json)

本轮已接入 maintainer 回收。恢复先完整回放目录，再枚举物理对象。对于无目录记录的普通 Create，文件后端检查永久头和文件长度，spdk blob 后端核对映射 UID、头页、创建几何并检查所有已分配范围是否为零。释放前重查当前目录、修复预留和活跃读者。缺少归属证据、内容非空或映射冲突时保留物理证据。在 SPDK AIO 上用 journal.write 失败中断 Create 后，测试要求重启后先得到 NotFound，再以同一 ID 重建、写入并完整回读。[实现](../../src/chunkserver/local_chunk.cc) · [混沌门禁](../../tests/chaos/aio.py)

## 数据契约与验收条件

从 footer 恢复 Seal 需要先完成数据屏障。已持久化 Deleted 的物理回收由后台重试。等待 IO 槽的读在请求截止时间释放名额和页，已经提交的 IO 继续由原 owner 持有。按故障场景核对的运行记录见[三项门禁复测](../../tests/chaos/results/2026-11-19-p0-recovery-deadlines/summary.json)。

逐 Chunk 容量版本之后，启动恢复已支持单对象读错误隔离。三次检查仍收到 EIO 或 IoTimeout 时，健康对象继续上线，问题对象以 Broken 等待同 owner 后台复查。恢复目标随 checkpoint 和 journal 持久化。已提交 IO 永远缺少完成事件仍需单独处理。[生命周期恢复](lifecycle-recovery.md)

- 成功 Read 必须与独立保留的输入字节相等；CRC/页位置/长度不符必须报错，不能返回错误数据。
  正常 Read 在全部页验证完成后才发送成功响应，保持该边界。
- 普通 Append ACK 仍表示 IO completion，不增加逐请求 WAL 或 fsync。崩溃恢复可以得到未 ACK
  的完整/部分追加，也可丢失损坏的尾部；观察长度不等于提交长度，不能据此实现 exactly-once。
- Sealed 健康见证 Chunk 在注入其他 Chunk 的故障后必须仍可读；将见证标为 Broken 不算通过。
- Deleted 不得复活；删除已 Broken 的 Chunk 后，内存查询和重启后的状态必须一致。
- 停止注入后检查请求额度归还；恢复成功后校验可读前缀，再实际追加并读取新数据。
- Trim 沿用用户确认的契约：应用记录废弃范围，不保存位图；读废弃页可以返回零或 CrcFailed。
  CRC32C 是偶发损坏检测，不是数学上的零碰撞保证；同地址的历史内容、底层设备写入承诺及上层
  写者 epoch 也需要各自的协议保证，不能只靠 CRC 推导绝对可靠性。

## 已复现并修复的问题

| 优先级 | 原版本行为与复现 | 本次实现 | 回归条件 |
|---|---|---|---|
| P0 | 交换 Sealed Chunk 的两个完整 4 KiB 页，页内 CRC 原样保留；重启后 Read 返回 OK 和交换后的错误字节 | 页 CRC32C 同时覆盖 format、Chunk ID、逻辑页号；6 字节页头不变，不复制载荷 | 同 Chunk 换页、跨 Chunk 换页均 CrcFailed；其他 Chunk 正确 |
| P0 | 文件后端发生未经 Trim 的内部空洞，重启 Read 返回 OK 和零值；文件系统 hole 本身不能证明是用户废弃的数据 | 删除从 hole 合成有效零页 CRC 的逻辑；保留原始字节，由页校验返回 CrcFailed | 实际 punch-hole 前后重启、已分配全零页均报错；相邻数据仍正确 |
| P0 | 首次 checkpoint 前移走 SPDK 元数据 journal，服务按新空目录启动，丢失 Chunk 列表，已删除 ID 可以重新 Create | 已初始化磁盘缺少 journal 必须拒绝启动；只有明确的新盘初始化可创建 journal | 拒绝启动且不新建日志；恢复原 journal 后原数据及 Deleted 一致 |
| P1 | journal 恰好写满时发现数据损坏，恢复期间持久化 Broken 返回 NoSpace，重复重启都失败 | 完整扫描后绑定临时 checkpoint 执行轮转；未 journal 的 Broken 暂不进入 checkpoint 可见状态 | 每段 3 条，6 个损坏 Chunk，跨多次轮转和第二次重启，健康数据保持可读 |
| P1 | Broken 后 Delete 成功，但 GetInfo 仍 Broken、Read 仍 ChunkBroken；重启才显示 Deleted | 持久 tombstone 发布后清除易失 fence，GetInfo 以 Deleted 为准 | 删除前后及重启后状态、Read 错误码一致 |
| P1 | 将已有 2 MiB spdk blob 的配置改为 1 MiB，启动成功，第一次读将健康 Chunk 永久标 Broken | 枚举 spdk blob 时先检查配置几何尺寸；不一致返回 InvalidArgument，不修改生命周期 | 错误配置拒绝启动，journal 原字节不变，恢复配置后完整读取 |
| P1 | 已被 checkpoint 观察到的尾页变成全零，恢复长度变短，但没有 TailRolledBack 标记 | 同时比较 checkpoint 观察长度和恢复长度，全零后缀缩短也记录回退 | 两页退至一页、一页退至空，均 flags=Recovered\|TailRolledBack |

实现入口：[页格式](../../include/kyte/protocol/chunk_format.h)、[恢复协调](../../src/chunkserver/chunk_recovery.cc)、
[SPDK](../../src/chunkserver/spdk_chunk.cc)、[Chunk 状态](../../src/chunkserver/local_chunk.cc)、
[启动](../../src/service/chunkserver_host.cc)、[journal](../../src/chunkserver/chunk_journal.cc)。
恢复临时状态利用 ChunkState 的现有 padding，不扩大每条目录记录；没有新增逐 Append 元数据 IO。

本次审查时的磁盘格式为 data/footer 4、journal 3、checkpoint 4、Blobstore type `KyteChunkV3`。现行创建身份、journal 和 checkpoint 格式见[创建与恢复](spdk-blob-writes.md)。
按开发阶段约定拒绝旧格式，不含兼容分支或自动迁移。未对既有非测试数据进行转换或格式化。

## 第一版 SPDK AIO 混沌程序

统一入口为 [tests/chaos/run.py](../../tests/chaos/run.py)，执行
[aio.py](../../tests/chaos/aio.py) 中的独立校验；
[chunkserver_chaos](../../tests/chaos/chunkserver_chaos_server.cc) 复用真实 ChunkServerHost、RPC、
ChunkFS、SPDK Blobstore 和 AIO。测试只创建 `/data00` 指定 scratch 下的新镜像，实际检查 O_DIRECT。

| 场景 | 注入与核验 |
|---|---|
| IO 错误 | 读、写、写完成后报错、Create/Delete、flush；IoError/IoTimeout/NoSpace；检查部分副作用和隔离状态 |
| IO 永不完成 | 只针对测试镜像的 io_submit 接受请求但不产生 CQE；真实 callback、IO 槽和 DMA 保持在途 |
| 网络异常 | 实际 socket 收/发失败；头、载荷、CRC 位翻转；错误请求不写入；响应丢失不推导操作未执行 |
| 内存 | DMA 分配失败；运行中突然降低实际全局分配预算；确认分配拒绝计数，解除预算后继续运行 |
| 崩溃 | header、部分 body、完整发送、Append ACK、Delete、Seal 时 SIGKILL；checkpoint/journal 同时轮转 |
| 并发 | 8 个 worker 写读 16 个不同 Chunk，穿插 Delete，并注入读写与网络故障，随后重启 |
| CPU 竞争 | 两个计算进程绑定到 owner 同一个逻辑核，持续校验读出的内容 |
| 数据/元数据损坏 | 整页错位、全零尾部、缺失 journal、满 journal、多次恢复、误改容量 |

每站点固定 100% 命中一轮，再以 10%/35%/80% 概率选择试验；概率是注入概率，不代表生产发生率。
seed 加每站点命中次序、计划和命令共同复现，多线程调度不能仅凭 seed 精确重放。
成功路径与异常路径均有独立输入 oracle，不以重新计算服务端 CRC 代替内容一致性判断。
`results.json` 记录 `passed/failed/availability_gaps`，有可用性缺陷同样返回非零。

## 仍需处理的生产阻塞项

| 优先级 | 证据及影响 | 建议下一阶段交付 |
|---|---|---|
| 已交付 · 限时停机 | 在途 IO 无回调时，客户端先断开，停止工具在宽限期届满后通过同一个 pidfd 强杀并确认旧实例退出 | 真实设备持续故障、跨实例旧 IO 隔离与自动重启仍需单独验收 |
| 已修复 · AIO flush | 原生 flush 的完成事件延迟 200 ms 时，其他 Chunk 的冷读和管理请求均可在延迟窗口内完成 | 保留首次写标记、footer、flush、journal 的持久化顺序，普通追加继续按数据 IO 完成回复 |
| 已修复 · 准入 | 基线中一笔请求超过约 50 ms 会触发节点级拒绝 | 现使用固定 QPS 和硬资源预算。最老年龄、延迟、抖动及失败统计只做观测。SPDK AIO 回归同时验证慢请求期间另一个 Chunk 的完整页读写，以及缺失完成事件期间的健康读 |
| P1 | 内存测试只证明受管分配拒绝能收敛；当前预检仅识别 cgroup v2，本机为 v1，缺少运行中 RSS/PSI/系统压力反馈 | 补全 cgroup 层级识别，控制面预留、压力下尾缓存/空闲 DMA 回收；在独立可写 cgroup 中压低硬限额、触发 OOM-kill 后验证恢复 |
| 已修复 · IO 错误分类与旧数据 | spdk blob bdev 保留 AIO errno。实际提交拒绝返回 NoSpace，旧数据可读。追加可能部分生效时保留已发布长度，对后续修改设置恢复标志 | 调用方从 GetChunkInfo 读取标志，恢复后按原 offset 核对内容 |
| P1 | journal 半条、CRC 错、缺失或 chunk_journal_sn 断裂仍会拒绝启动，避免丢失 Delete 后错误重建目录 | 保留当前拒绝语义，补离线诊断/人工恢复工具与元数据备份；分布式层提供可验证的外部修复来源，再考虑自动降级 |
| P1 | 超时不是取消，修改请求可能已经执行；Client 出错 channel 会退役，尚无自动重连；无写者 epoch/去重 | 明确 OutcomeUnknown 后 GetInfo/重建 Client 流程；分布式写者任期及重试协议单独设计，不盲目重放 |
| P1 | Writable 厚分配的尾部扫描、回收积压和无法确认归属的 spdk blob 仍影响海量 Chunk 的恢复时间与容量。日志 stderr 可同步阻塞 | 已接入 Deleted 名额释放与 spdk blob 对账。后续验证长稳规模恢复、受限 scrub、确认归属后的孤儿回收和日志接收端阻塞。 |

服务退出时先关闭 RPC 监听和活动 socket，再停止管理端与周期 checkpoint。请求已经发送且响应尚未收全时，SDK 对读、查询和修改都返回 OutcomeUnknown。Read 可以另行发起，修改先对账。原 owner 持有已提交 IO 的 DMA、spdk blob pin 与回调，继续 poll 排空。

Linux 单机通过 `python3 scripts/stop-chunkserver.py PID` 执行受监督停止。默认先发 SIGTERM，2 秒后仍在运行才发 SIGKILL，可用 `--grace-ms` 调整。两次信号及退出确认共用同一个 pidfd。退出码 0 表示观察到进程在升级信号前退出，75 表示已强杀并确认退出，1 表示停止失败或 SIGKILL 后两秒仍未观察到退出。直接向服务发 TERM 时，限时升级由调用方的进程管理器负责。

强杀后，重开同盘还需要确认盘锁可获取、旧 IO 已收敛或设备已隔离。已退出的 PID 只能证明旧进程结束。停止工具不自动重启。当前测试在新实例启动前解除注入，未覆盖持续跨进程的硬件错误。[停止工具](../../scripts/stop-chunkserver.py) [三轮记录](../../tests/chaos/results/2026-11-18-shutdown/summary.json)

## 日志与指标

故障日志包括 `rpc_failed`、`chunk_fenced`、`chunk_write_recovery_required`、`journal_append_failed`、`recovery_transition`、
`chunk_recovery_rollback`、`spdk_io_failed`、`spdk_completion_pending`、`rpc_stalled`；
携带 Chunk/spdk blob、页号、offset/length、tag、chunk_journal_sn、错误码和原因，热错误路径稀疏打印。
新增低基数 `kytestore_chunkserver_store_fenced`，纳入 OpenMetrics、Remote Write 和周期日志。
沿用 IO pending/wait、writer/tail wait、inflight、DMA、预算拒绝与错误分类计数。
故障测试保存实际 `/metrics` 快照，并确认永不完成 IO 出现在队列指标中。
当前日志/metrics 不能替代外部进程监督，owner 被同步调用阻塞时周期打点也会迟到。

初次复现使用未打补丁的上游 SPDK `a2f2a0b2794366fe1e42b97061782aae25119457`。
`module/bdev/aio/bdev_aio.c` 的 `bdev_aio_flush` 同步调用 fsync，
`module/blob/bdev/blob_bdev.c` 的 `bdev_blob_io_complete` 将失败转为 -EIO。
当时的矩阵 `round-0/fault-14` 同时记录底层 `io_submit returned -28` 和 RPC `io_error`。本轮已在两个模块修正上述行为。[依赖补丁](../../cmake/spdk-v25.09-aio.patch)

## 验证范围

实际后端为 `/data00` 上 SPDK AIO → ext4 → 来宾 virtio 块设备，非 NVMe PCI 直通。
没有执行真实断电、硬件 reset、kernel hung-task 或全机内存耗尽；本机 cgroup 只读，未假装完成
OS OOM-kill 验收。CPU 压力是短时同核竞争，尚非数小时长稳。数据丢失率极低的结论需要故障模型、
设备持久化契约和长期统计共同支撑，不能用三组种子或行覆盖率推导。

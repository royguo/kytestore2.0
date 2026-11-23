# 单机 ChunkServer 加固计划

更新于 2026-11-19，新增[后台任务迁移与监控计划](#后台任务迁移与监控计划)。基于当前工作树的生产能力评估，不把既有行覆盖率或
SPDK malloc 基准等同于物理设备、资源耗尽和长稳验证。

截至 `cf90d29`，整页错位、文件空洞静默错误和缺失 journal 误初始化已有修复及回归。
单笔慢 IO 触发节点级准入拒绝的问题已修复。已完成排队写期限和 SPDK AIO 异步 flush。外部停止命令已覆盖永久缺失完成事件时的限时退出。设备持续故障时自动隔离与重新上线仍待交付。[异步 flush](../../tests/chaos/results/2026-11-18-native-flush/README.md) [停机记录](../../tests/chaos/results/2026-11-18-shutdown/summary.json)
依据见[单机可靠性审查](chunkserver-reliability.md)，交付与验收见[阶段 4 执行顺序](#阶段-4-执行顺序)。

## 范围与约定

- 用户入口继续称 SDK；C ABI、ClientCore、ChunkServerClient 称 Client。
- 单 Chunk 单写者、追加写、精确读取；跨 SDK handle 的写者归属由应用保证。
- 普通 Append ACK 表示 IO completion；保持 best-effort 恢复，不增加逐 Append WAL、
  ACK ledger 或 exactly-once 协议。
- 开发阶段只实现最新格式，不新增旧格式兼容分支。
- 阶段 1、2 已完成；阶段 3 已开始交付 ChunkServer 指标与日志，性能与规模继续单独验收。
- 本轮新增及重构代码不使用匿名 namespace；工具逻辑归入具名类或所属类，
  核心数据结构、配置和协议按领域集中定义，调用方不重复声明布局或默认值。

## 后台任务迁移与监控计划

宿主使用一份周期表注册维护任务，启动预检按实际启用的任务计算协程栈和 FD。每项在独立的 Photon owner 协程内运行，同类任务最多一轮在途。到期、轮转通知、在线改周期和退出由 maintainer 处理。各模块保留执行逻辑与测试。[注册与生命周期](../../src/service/chunkserver_host.cc) · [任务名和周期](../../include/kyte/maintenance_types.h)

| 任务 | 默认触发 | 执行边界 |
|---|---|---|
| chunk_meta_checkpoint | 周期 60 秒，另有满段通知 | 固定已同步的 journal 前缀，后台合并并发布快照和 head。前台满段只执行物理切换。 |
| recovery | 5 秒 | 恢复模块串行复查可重试的 Broken，重试未完成的物理删除。 |
| metrics | 启动首份，此后 30 秒，可热改 | reporter 在 owner 复制有界快照，编码、汇总日志、HTTP 及退避由现有上报线程处理。 |
| rpc_watchdog | 100 ms | RPC 模块更新请求年龄和准入观察窗口，嵌入模式使用同一调度实现。 |
| retention | 轮转发布通知、重启积压、30 秒重试 | journal 模块在辅助线程验证并删除过期代。运行中按归档截止 chunk_journal_sn 和代号定位，保留两代快照及前代截止点以后所有必需的 journal 段。 |
| blob_audit | SPDK 启动后及每 30 秒 | SPDK 模块每批最多检查 256 个 locator 或目录槽，记录孤儿、缺失、重复、无效和跳过数。 |
| tombstones | 5 秒 | 物理回收成功后，用现有 journal 持久化引用原 Delete chunk_journal_sn 的释放事件，再把目录槽交还空闲链表。 |

`maintenance_*` 反映调度延迟、在途时长、完成、失败和耗时分布。checkpoint 的屏障等待、锚点发布，以及修复、物理回收、目录释放、对账、上报缓存和远端确认分别计量。[指标定义](chunkserver-metrics.md)

设备持续挂起时，后台复查仍可能占住一个设备 IO 槽。下一阶段需为低优先级数据页 CRC 巡检确定 IO 预算，再随分布式层接入健康副本和修复来源。对已报告的孤儿及重复映射，需先获得可证明的归属再执行物理处置。[故障与恢复约定](lifecycle-recovery.md)

接入验收覆盖模块 UT、两轮 SPDK AIO 混沌、同 ID 重建竞争与带校验的读写和生命周期混合负载。高频 checkpoint 下的数据吞吐有回退，继续跟踪 P99 与轮转开销。[逐轮数据](../../tests/chaos/results/2026-11-19-maintenance-jobs/summary.json)

`chunk_meta_checkpoint` 已改为读取已同步的活动段前缀和所需归档段，支持快照期间追加及跨段恢复。[实现与复测](chunk-meta-checkpoint.md)

## 阶段 1：恢复、内存与 journal（已完成）

| 子任务 | 改动 | 验收要求 |
|---|---|---|
| 1.1 恢复错误分类 | 区分确定损坏、缺失和资源/操作失败；文件与 SPDK 路径一致 | EMFILE 重启失败后无新 Broken journal；恢复资源后所有健康 Chunk 可读；真实 CRC/footer 损坏仍隔离 |
| 1.2 统一内存预算 | C++ 堆与显式预留的外部内存共用总预算，保留普通对象/DMA 分工；暴露用量、峰值、拒绝 | 多线程、对齐分配、跨线程释放、配额耗尽和回收验证；预算不重复计费为实际 payload；准确说明与 RSS 的边界 |
| 1.3 OOM 收敛 | RPC 连接/请求、存储状态变更、journal/checkpoint worker 设置异常边界 | 分配失败返回明确错误；计数、锁和连接可回收；可能已修改的数据不得被误报为未执行；错误处理避免再次分配 |
| 1.4 journal 生命周期 | 分批回放，checkpoint 建立生命周期截止 chunk_journal_sn，轮转并回收过期代 | 多次轮转后恢复一致，保留待回收 Deleted 并重放已持久化的目录释放。最新 checkpoint 损坏时可从上一代和桥接 journal 恢复。 |
| 1.5 回归与证据 | 统一 UT 增加资源及轮转场景，复测 EMFILE；运行文件/SPDK 配置回归 | 保存命令、结果与边界；不沿用旧覆盖率声称新代码达到原覆盖率 |

内存第一版的硬预算指被计费的活跃 C++ 分配和外部预留总量。
Photon 栈按分配尺寸计费，allocator 保留页、OS 辅助栈、内核 socket 内存等仍不能用该数字直接证明 RSS 上界；
部署级进程硬上限与运行余量应在配置阶段明确，不把准入字节数叫作进程内存硬限制。

## 阶段 2：配置与启动逻辑（已完成）

| 子任务 | 目标与验收 |
|---|---|
| 单一配置模型 | CLI、环境、默认值和在线参数有唯一来源、明确优先级；拒绝未知参数、溢出及不适用的后端选项 |
| 消除重复与分歧 | 合并两套 runner 的通用初始化、信号、admin、checkpoint、退出逻辑；修复 SPDK 忽略 KYTE_ADMIN_PORT |
| 参数关系 | 区分进程预算、准入预算、DMA 池、SPDK 预留、tail cache、Chunk 容量及请求 hard limit；统一交叉校验 |
| 启动检查 | 启动时输出有效配置与来源；检查目录/设备身份、内存和 FD 余量；失败时完整清理资源 |
| 部署资源 | 显式 CPU/NUMA、运行内存余量与部署硬上限；避免 runtime 与辅助线程意外争用同一核 |
| 回归矩阵 | 文件与 SPDK 后端对同名通用参数有一致行为；无重复默认值和静默忽略的参数 |
| 代码组织 | 配置/核心类型/协议采用集中头文件；工具逻辑归入具名类；重构入口移除匿名 namespace，保留 Client/Server 构建边界 |

## 后续阶段

阶段 3 先交付 ChunkServer 标准监控接入，AdminServer 独立服务后续实现，约束见
[AdminServer 与 metrics 设计](adminserver-metrics.md)。节点默认每 30 秒聚合上报，
使用标准 Remote Write；接入用户自建 Prometheus 时不依赖私有上传协议。
ChunkServer 首版已实现周期聚合日志、可在线修改周期、Remote Write 和本地 OpenMetrics，
使用说明及边界见 [ChunkServer metrics](chunkserver-metrics.md)。AdminServer 尚未实现。

| 阶段 | 工作 | 验收依据 |
|---|---|---|
| 3 可观测性 | 分层延迟、错误/拒绝原因、内存池、空间、checkpoint 健康；低开销日志与有界请求 tracing | 运行中可定位压力来源和故障，无需退出进程；指标避免按 Chunk ID 建立高基数序列 |
| 4 可用性与规模 | FD/spdk blob handle 管理、海量目录、设备挂死检测与排空策略、长稳混沌 | 资源占用收敛；资源故障不污染持久状态；挂死时能进入明确的停止准入/进程恢复流程 |
| 5 性能验证 | 分层设备/ChunkFS/RPC/SDK 基准；单 Chunk 聚合写退化；大/小 IO 隔离；减少页封装复制 | 物理 NVMe/真实网络、多轮相同参数 A/B、P99 和 CPU/内存证据；不预先声称全链路 zero-copy 或已达极限 |

## 阶段 4 执行顺序

基线为 `cf90d29` 在 `/data00` 独立镜像上的 SPDK AIO。三轮共 216 个场景，成功读取的字节比对差异为 0，但三轮均有可用性失败。单个读没有完成回调时，另一个 Chunk 的读返回 `Busy`，发出 SIGTERM 后 2 秒仍未退出。给 AIO flush 注入 200 ms 延迟时，三轮的 `/stats` 分别耗时 201.1、201.6、201.2 ms。[原始汇总](../../tests/chaos/results/2026-11-18/summary.json)

### 分布式联调前的三个改动

三项改动都沿用同一个绑核的 Photon/SPDK owner。从 RPC 收包、原位 CRC、提交 IO、收取完成事件（CQE）到回包，用户态代码留在这个 OS 线程。一个请求的 fiber 等设备时让出执行权，owner 可以处理其他请求和完成事件。写入时 socket 的 iovec 指向请求 DMA 页的 payload，读取时响应 iovec 引用 SPDK 刚填充并校验的页。资源排队只记录请求和额度，跨等待保留原页的所有权。[SPDK owner 与 poller](../../src/chunkserver/spdk_chunk.cc)、[RPC 页收发](../../src/transport/photon_chunk_server.cc)、[现有复制边界](dma-zero-copy.md)

| 顺序 | 实现范围 | 必须通过的故障试验 |
|---|---|---|
| 1 · 隔离单个慢 IO | 已交付固定 QPS 限速，保留请求数、字节和 DMA 硬预算。最老请求年龄、延迟及失败率只作观测。后续再评估延迟准入。服务端写锁和 IO 槽已共用请求截止时间，首笔数据 IO 提交前再次检查。 | 有至少两个 IO 槽且有剩余 DMA 时，扣住 Chunk A 的回调，同时读取 Sealed Chunk B 的非尾页，核对 B 的真实 AIO 提交、完成和内容。分别测永不完成、读写回调迟到、同 Chunk 排队写过期，以及额度耗尽后的有界拒绝。 |
| 2 · 同一 owner 异步 flush | 已在固定版本的 Linux SPDK AIO bdev 中实现原生异步 FLUSH，复用普通 IO 的 channel、完成队列与 poller。使用现有 NVMe bdev 的原生 flush 路径。单个 Chunk 的首次写标记、footer 及 journal 按下述顺序推进。依赖补丁纳入仓库的可复现构建。 | 将测试注入点从同步 `fsync` 移至目标镜像的 flush 完成交付。owner 持有真实 CQE 并按单调时钟延迟交付 200 ms，持续轮询、释放其他 CQE。用新提交的非尾页读和管理请求验证进展，确认 Seal 始终等到 flush 和 journal 完成。另验提交队列满、错误完成、冷 spdk blob 打开和各持久化边界中途退出。 |
| 3 · 整盘停顿时限时排空 | 现有 poller 分开记录 owner 心跳、设备真实提交和完成进度、最老在途年龄，覆盖数据及 flush。仅在有在途 IO 时判断无进展，必要时在预算内发一笔探测。确认设备停顿或长期挂起 IO 耗尽额度后，owner 停收数据、停发新 checkpoint，继续 poll 排空。进程外 supervisor 观察心跳和排空期限，负责超期终止、启动新实例，数据页和设备 channel 始终归原 owner。 | 分开测空闲、单笔卡住但其他 IO 有完成、全盘停止完成、owner 卡在系统调用、CPU 竞争。即使 owner 仍有心跳，也要执行已启动的排空期限。确认旧实例已退出、盘锁已释放且旧 IO 已收敛或被设备隔离，才重开原盘。若未能隔离，节点保持离线并告警。 |

当前 `Completion` 在请求 fiber 的栈上。第一版让已提交的请求保留这个 fiber、DMA、回调上下文、spdk blob 引用、IO 槽和必要的写锁，直到真实完成或旧实例安全终止。回调只结算一次，设备仍在途的资源始终计入上限。确定尚未执行的排队写过期用 `DeadlineExceeded`，额度耗尽用 `Busy`。修改可能已执行而响应丢失时，SDK 返回 `OutcomeUnknown` 并禁止自动重放。一次设备超时只影响运行时健康，持久化 `Broken` 需要损坏证据。

#### AIO 持久化与元数据

- ChunkFS 继续调用 `spdk_bdev_flush`。AIO 驱动用 `io_prep_fsync` 在当前 channel 的 `io_ctx` 向原镜像 fd 提交 `IOCB_CMD_FSYNC`，复用 bdev 请求内的 IOCB。flush 无 payload，长度和读写 flags 为零。恰好提交一笔才计入在途，`EAGAIN` 走有界背压。原 owner 的 poller 收到结果为 0 的 CQE 才完成 barrier，失败沿原请求上报。服务就绪前检查后端支持，遇到不支持的实现要报错。Linux 5.15 的文件同步由内核工作队列执行，ChunkServer 的提交、轮询、回调均留在 owner。直通 NVMe 在设备需要 flush 时走原生队列。[SPDK AIO 源码](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/module/bdev/aio/bdev_aio.c#L205-L273)、[Linux AIO fsync](https://github.com/torvalds/linux/blob/v5.15/fs/aio.c#L1484-L1511)
- 显式等待前置写完成再提交 barrier。首次写先持久化 spdk blob 的首次写标记，再提交数据。Seal 按 footer 写完成、镜像 flush 完成、Sealed journal 持久化、回复成功的顺序推进。Delete 先持久化 tombstone 再回收 spdk blob。普通 Append 继续按数据 IO 完成回复。首次写通过对应 spdk blob 的标记和 pin 在原 owner 等待，Create、Delete 的最终 flush 也在目录锁外完成，等待期间其他 Chunk 可以打开冷 spdk blob。[ChunkFS](../../src/chunkserver/spdk_chunk.cc)、[Chunk 生命周期](../../src/chunkserver/local_chunk.cc)
- Create、Seal、Delete 的成功回复还依赖单独的 journal 文件，journal 满段会触发 checkpoint。两者现有实现均使用工作线程。按完整请求链路的 RTC 要求，将这部分作为第 2 项的单独提交。在同一 owner 上用有界元数据 io_uring（关闭 SQPOLL）提交 journal 的对齐写和 datasync，以及 checkpoint 的分批写、文件 fsync、链接或重命名发布及目录 fsync。回到 owner 后推进 chunk_journal_sn 和状态。启动时枚举并校验现有代，运行中按已知代回收，保留最近两份有效快照和桥接 journal。沿用原有持久化格式及次序，在轮转期间逐步注入失败或杀进程，验收原盘重启。[Journal](../../src/chunkserver/chunk_journal.cc)、[Checkpoint](../../src/chunkserver/photon_chunk_meta_checkpoint.cc)

2026-11-18 在本机 Linux 5.15.120、`/data00` ext4 独立 O_DIRECT 文件做了原生 libaio 探测。每轮单线程依次执行 128 次 4 KiB 写、等待写完成、提交完整 fsync，最后重开文件逐块读取比对。三轮 384 次 flush 在提交返回后的首次零超时轮询均尚未完成，随后由各轮同一 TID 收到全部成功 CQE，1.5 MiB 读回一致。三轮 flush 提交 P99 为 5.8、3.7、4.5 µs。同时探测到本机 `io_uring_setup(flags=0)` 成功，内核报告支持 WRITEV、FSYNC、OPENAT、LINKAT、RENAMEAT 和 UNLINKAT。现有 Photon 构建关闭了 io_uring。现已完成 SPDK AIO 补丁及端到端故障延迟验证。journal/checkpoint 的元数据 ring 与真实掉电验收属于后续工作。

#### 混沌与性能验收

以下是建议的 AIO 试验门槛，生产超时另按部署设备和负载校准。

- 复用种子 `20261118/19/20`，要求三轮均通过新增断言。所有成功 Read 与独立保存的输入逐字节相同，健康见证 Chunk 保持可读，已确认 Delete 的 ID 不复活。对原有 78 个进程崩溃样例，继续逐例记录已 ACK 数据的丢失量，以基线的 0 字节作为这组样例的回归门槛。另行注入的尾部介质损坏按可验证前缀及回退标志验收。
- 在测试构建全量采集 owner TID 及页地址，对照 socket iovec 的 payload、ChunkFS 页基址、后端 IO 缓冲与回包 iovec。按逻辑页 payload 对齐的完整页读写要求 `staging_copy_bytes=0`，并核对每一页地址及范围。非对齐尾页另计现有复制字节，普通 TCP 仍有内核复制。所有权断言覆盖成功、错误和迟到完成。[已有 DMA 边界](dma-zero-copy.md)
- 延迟交付真实 CQE 的试验检查协程调度、DMA 生命周期和 ACK 顺序。另在真实存储压力下测提交耗时、完成耗时及 owner poll 间隔，区分 `io_submit` 自身停顿与设备内部串行。设备全盘停顿时验收有界准入、诊断和退出，健康物理读进展只在设备仍处理其他命令的场景验收。[已有提交耗时对照](../benchmarks/2026-11-16/aio-submit-investigation.md)
- 在预热、固定 owner 核且无额外 CPU 竞争的条件下，收集至少 100 个与延迟 flush 重叠的管理请求，目标 `/stats` P99 低于 50 ms。全盘挂起试验暂用 500 ms 无进展阈值、1 秒排空预算，从持续无进展开始到旧进程退出的目标为 2 秒。另记新进程启动、恢复和首次成功物理读的时间。
- 在同机同盘上用关闭注入的 Release 二进制对比 `cf90d29`，至少五组配对运行，覆盖 4 KiB、64 KiB、大 IO 和多 Chunk 混合读写。对照吞吐、P99、CPU、DMA 峰值与复制字节。若吞吐中位数下降超过 5%，先复测并定位原因再合入。

### 生产放量前的后续工作

| 优先级 | 工作 | 验收依据 |
|---|---|---|
| P1 · 内存压力 | 后台采集实际 cgroup v1/v2 限制、事件与 RSS。在总预算内为诊断和退出预留资源。受压时先收紧数据准入，回收可驱逐的尾页与空闲 DMA。 | 在独立可写 cgroup 内制造内存竞争和真实 OOM-kill，分别检查有余量时继续服务、解除压力后恢复，以及被杀后重开原盘。保存内核事件和数据比对。本机只读 cgroup 上的分配器注入单独计数。 |
| P1 · IO 错误与 Client 重连 | 已贯通 Linux AIO 到 SDK 的 NoSpace、IoTimeout 与 IoError。后续为失效通道增加带退避重连，供新请求使用。 | 用读请求或确定未修改数据的请求注入 ENOSPC、ETIMEDOUT，在 RPC 和 SDK 分别验证 `NoSpace`、`IoTimeout`，并核对故障日志。只能确认通用 IO 错误时保留 `IoError`。写入后回包丢失时应返回 `OutcomeUnknown`，重连后按原 offset 核对内容及无重复追加。仅凭 GetInfo 的长度无法判断该请求是否成功。 |
| P1 · 元数据与长稳 | 先提供只读 checkpoint/journal 诊断，定位磁盘身份、段、chunk_journal_sn、CRC 和缺失范围。按 1 千、10 万实际 Chunk 拉升负载，穿插增删、轮转、重启、CPU 竞争和慢日志接收端。 | 损坏元数据保持原样，已删除 ID 不复活。记录恢复时间、扫描字节、FD/spdk blob、RSS/DMA 高水位及健康读 P99，至少跑一轮 24 小时，识别随轮次持续增长的资源。直通 NVMe、硬件 reset 和断电另需对应环境。 |

三个联调前改动共用同一组低基数指标，包括在途 IO 数与最老年龄、提交与完成数、owner 心跳延迟、flush 排队和耗时、准入拒绝及退出原因。Chunk ID、请求 tag、操作、offset、底层错误放在限频事件日志，便于按请求核对注入、完成、退出及恢复。

## 已确认的起点问题

- EMFILE：50 个已验证健康 Chunk，在 NOFILE=32 下重启后 28 个被永久误标 Broken；
  恢复正常上限仍不可读，数据文件哈希不变。
- journal：完整历史常驻内存且每次从 chunk_journal_sn 0 回放，没有安全轮转。
- 内存：当前局部队列/缓存/DMA 上限没有统一总预算；RPC/存储有未捕获分配异常。
- 性能：已有 SPDK malloc 基准中单 Chunk 64 KiB 聚合写下降 16.2%；物理 NVMe 未验证。

## 阶段 1 实施结果

| 子项 | 交付与验证 |
|---|---|
| 恢复分类 | 文件 open/stat/read/truncate/sync 与 SPDK read/write/flush 操作错误直接中止恢复；只有确认损坏才进入 Broken。50 个健康 Chunk 在 NOFILE=32 下恢复失败，journal 原字节不变；恢复资源后 50/50 可读。内存不足和 SPDK IoTimeout 也不污染持久状态 |
| 内存预算 | jemalloc/system 下的全局 C++ 分配、Photon 栈与 SPDK 外部预留共享预算；standalone 默认 1 GiB、启动参数 `--memory-limit-mib`；admin 暴露总量、分项、峰值、拒绝数。实际多线程分配、对齐与跨线程释放验证通过 |
| OOM 收敛 | RPC/admin handler、连接注册、存储修改、后台 journal/checkpoint 与文件启动资源有清理边界。Read OOM 后原连接仍可用；修改效果不确定时 fence store；目录发布失败禁止轮转。修复当前 Photon `thread_create11` 在栈分配失败后解引用空指针的调用风险，启动/accept 预算耗尽均验证 |
| journal 治理 | 生产恢复分批回放、不常驻全历史；默认每段最多 65,536 条事件；按全局 cutoff chunk_journal_sn 发布 checkpoint 并轮转。正常保留两代快照、一段桥接日志和活跃后缀，保留 Deleted；最新快照损坏可回退；四个轮转故障点及 journal 提交后目录发布失败验证通过 |

| 验收 | 最终结果 |
|---|---|
| Debug + Photon/SPDK + fault | 36/36 |
| Release + Photon/SPDK，无 fault | 33/33 |
| 最小 Release，system allocator | 9/9 |
| 清空计数后仅完整 UT 的自有生产代码行覆盖率 | **3837 / 4089 = 93.84%**；函数 95.9%，分支 54.6% |
| 实际 standalone 配置 | 256 MiB 文件服务完成纯 C Client 读写且 stats 对账；非法/溢出限额拒绝；128 MiB 下 SPDK 外部预留明确 OutOfMemory |

证据、命令、二进制 SHA、工作树源码哈希见
[阶段 1 测试结果](../../tests/ut/results/2026-11-17-hardening/README.md)。
最新契约见 [恢复](lifecycle-recovery.md)、[内存预算](memory-budget.md) 和
[API](single-node-api.md)。

本次升级为 **journal format 2 / checkpoint format 3**，按开发阶段约定不提供旧格式兼容或
自动迁移；旧目录不会被自动重建。page format 2、Chunk footer format 3、wire v3 不变。
普通 Append 仍没有逐写 journal/flush。未进行新的性能 A/B、物理 NVMe 或掉电验收。

## 阶段 2 实施结果

| 子项 | 交付 |
|---|---|
| 配置模型 | `ChunkServerConfigLoader` 统一 CLI > 已注册环境变量 > 默认值；重复、未知、溢出及后端不适用参数明确拒绝；输出有效配置与来源 |
| 公共 host | 删除重复的 file/SPDK runner；共用恢复、RPC/admin、checkpoint、信号、排空与清理。两种后端均遵守 `KYTE_ADMIN_PORT`；在线配置重启后回到解析出的启动值 |
| 参数关系 | 总预算、runtime/SPDK/DMA、控制及连接 fiber 栈、tail cache、准入量和工作余量统一规划；自动推导连接数。在线请求/字节上限受启动资源限制；自动 journal 轮转与周期 checkpoint 共用配置 batch |
| 资源预检 | `--check-config` 不产生磁盘副作用；检查目录、AIO 镜像、NVMe BDF/既有驱动、NOFILE、可见 cgroup v2 内存限制；部分启动失败后释放 listener/磁盘锁 |
| CPU / NUMA | owner 绑核，journal/checkpoint/lifecycle 与 DPDK 控制线程使用 helper mask；支持显式 NUMA 内存绑定并恢复旧策略。逻辑 CPU affinity 经进程实测；单核 fallback 明确报告共用 |
| 代码组织 | 核心 Chunk/Client struct、统一 options、RPC 操作号/槽位、page/footer、identity/journal/checkpoint、SPDK mapping 集中定义。新增/重构生产逻辑采用具名类和成员函数；纯协议与 Photon IO 分离 |

配置细节与全部参数见 [server-configuration.md](server-configuration.md)，
类型/协议入口与后续代码规则见 [code-organization.md](code-organization.md)。
最新验证结果记录在 [阶段 2 测试证据](../../tests/ut/results/2026-11-17-config/README.md)。
Debug 39/39、Release 36/36、仅文件后端 31/31、最小构建 10/10，独立安装消费者 1/1；
最终代码清空计数后仅 UT 的生产行覆盖率为 **4206/4452 = 94.47%**。
本轮没有改变 page 2 / footer 3 / journal 2 / checkpoint 3 / wire 3 的版本，
没有添加兼容分支或逐 Append WAL/flush。

## 下一阶段需解决的具体问题

| 优先级 | 当前问题 | 下一阶段交付 |
|---|---|---|
| 已交付 | Append/Read 分层耗时、DMA 等待/占用、SPDK 回调与恢复分离、复制字节、准入原因；默认请求采样 1/64 | 验证与既有聚合写回退归因见 [分层性能报告](../benchmarks/2026-11-17/io-layer-performance.md)；文件后端仍无独立回调计时 |
| 已交付 | ClientCore 排队/聚合/CRC 分层，SDK/C 快照与 OpenMetrics，writer/tail/DMA/data IO/恢复/上报队列监控 | [客户端与队列性能报告](../benchmarks/2026-11-17/client-metrics-performance.md)；硬件 SQ/CQ、Photon runnable、metadata helper 队列仍未细分 |
| 已交付（2026-11-18） | RPC 与数据页共用 DMA，完整 CRC 前不写入/发成功头；独立请求容量与 IO 深度，新增 request DMA / io_wait 监控 | [设计及边界](dma-zero-copy.md)、[多轮对照](../../tests/benchmarks/results/2026-11-18-dma/README.md)；尾页小量复制和 TCP 内核复制保留 |
| P0 | checkpoint/journal 清理失败、空间耗尽、OOM 缺少持续健康视图 | 阶段 3：checkpoint 最近成功/失败、journal chunk_journal_sn/段大小/保留字节、空间、FD/spdk blob、内存分项和拒绝；低基数指标与告警条件 |
| P1 | 当前 tracing 仅有有界事件片段，logger 同步输出仍可能影响 owner | 阶段 3：采样请求 ID/跨层关联、有界缓冲、限频及丢弃计数；测量日志/追踪开启与关闭的开销 |
| 部分交付 / P0 | FD/spdk blob 有界 pin/LRU、空 spdk blob 快速恢复、无 Trim 位图已实现；目录/快照临时副本和 Deleted tombstone 仍增长 | 下一步：元数据记录预算、流式 checkpoint load、tombstone 紧凑表示；见 [规模加固](chunk-scale-hardening.md) |
| 部分交付 / P0 | 受监督停止已具备排空期限，完整的设备无进展检测、故障隔离与自动上线尚待交付 | 按[阶段 4 执行顺序](#阶段-4-执行顺序)验证单 IO 隔离、整盘无进展时退出和原盘重启 |
| P1 | 真实 NVMe/网络尚未验收；小 IO 写收益不稳定；聚合写已有网络 CRC 软件成本归因，历史 -16.2% 幅度未稳定复现 | 阶段 5：真实设备多轮 A/B、64 KiB 写 CPU profile、混合 IO、慢客户端占页、监控持续开销 |

统一预算限制计费分配与外部预留，工作余量还不是管理/退出的专属应急池，
受管预算也不等于 RSS 上界。`--check-config` 不设置 cgroup、不绑定 NVMe driver、不保证实际
设备初始化成功；严格资源隔离、物理 NVMe DMA、断电恢复和长期性能仍需独立验证。
未涉及的历史 allocator/CRC 等匿名 namespace，随对应模块后续重构按规则收敛。

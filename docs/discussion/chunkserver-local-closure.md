# 单节点 Chunk 闭环与接入 Blob 前的门禁

2026-11-22 复审 `feature/chunk-repair` 工作区。直接 Chunk 调用的边界是一个明确指定的 CS。Blob 拥有逻辑顺序、写者权限、写入确认和副本放置。当前接口可以供 Blob、RS、MS 做 mock 联调。本轮已将 Delete、Trim 绑定本地实例，并隔离启动时对单个封存 footer 的读取失败。Create 与 Delete 的 journal 提交和客户端重试契约见发布文档。[SDK 分层](client-library.md) · [本次验证记录](../../tests/chaos/results/2026-11-22-single-node-review/acceptance.json)

本次审议从 SDK 写游标、部分成功回执、盘身份、坏页范围和物理覆盖写五个方面核对单机行为。下表给出 KyteStore 对应的实现与实测。

## 已有的本地闭环

| 能力 | 实际保证与边界 | 实现依据 |
|---|---|---|
| 创建和追加 | 指定逻辑 ID，检查占用，写本地实例 header 并持久化 Create。普通 Append 必须从本地 EOF 开始，同一 Chunk 单写，多 Chunk 并发。偏移不符返回本机观察，写完成结果未知时保留原可读前缀供裁决。 | [本地存储](../../src/chunkserver/local_chunk.cc) · [回执与读取契约](single-node-api.md) |
| 读取和封存 | 按页校验数据和实例。只读损坏副本按可读边界服务，不可用副本拒绝数据 IO。带实例 ID 和版本的封存决定可以收短长副本、标出短副本缺尾，恢复可接续已经持久化的决定。常规 Append 确认 direct IO 完成，Seal 才等待持久化屏障。 | [磁盘布局](../publish/chunk-layout.md) · [封存与恢复](lifecycle-recovery.md) |
| 重启和垃圾回收 | checkpoint 加 journal 恢复本地目录，检查 header、可恢复的 EOF 与 footer。Delete 持久化后，维护任务处理物理对象、孤儿映射和可释放的 Deleted 记录。释放后同 ID 可以显式新建。 | [恢复协调](../../src/chunkserver/chunk_recovery.cc) · [维护任务入口](../../src/service/chunkserver_host.cc) |
| 巡检与修复 | 前台读、启动和巡检记录损坏证据。已封存或已有封存决定的副本可修页、补尾或整块替换。目标完全缺失时有显式安装接口。源数据按固定读视图读取，发布前验证目标与拓扑版本。健康源和权威封存信息由调用方提供。 | [巡检](../../src/chunkserver/chunk_scrubber.cc) · [修复与发布](../../src/chunkserver/chunk_repair.cc) |
| 实际运行能力 | RPC 准入、队列与内存上限、维护带宽、指标和节点心跳均已接入。默认进程使用 mock 控制面，数据 IO 可走真实 Photon → spdk blob → SPDK AIO。 | [节点成员关系](chunkserver-membership.md) · [准入](admission-controller.md) · [指标](chunkserver-metrics.md) |

## 本轮修正与待决事项

Delete 和 Trim 现在都携带作出操作决定时的本地 UID。整块修复或删除后同 ID 重建都会换 UID，重发旧请求返回 `Conflict`，新实例的有效数据仍可逐字节读回。相同 ID 的不同磁盘各有自己的 UID。[SDK 操作契约](../publish/sdk.md)

启动恢复读封存 footer 时，第一次返回错误、第二次成功的 Chunk 保持健康。三次均返回设备错误时，CS 记录错误和本地 UID，持久化封存阶段的 `BrokenReadOnly`，加入维护复查并继续启动。SPDK 已提交且未完成的读到期后保留原 DMA、句柄和 IO 名额，有剩余配额时其他 Chunk 继续启动服务。迟到的成功回调释放资源，恢复健康需要维护任务重新验证。测试分别覆盖单 IO 名额和双 IO 名额。[恢复契约](../publish/chunk-layout.md) · [本轮实测](../../tests/chaos/results/2026-11-22-instance-footer/acceptance.json)

### Create 重试由 SDK 裁决

Create 使用调用方给定的 `chunk_id` 和创建选项。对已占用 ID 再次发送合法的 Create，CS 返回 `AlreadyExists`，已有实例保留原 UID、长度和数据。该回执只说明 ID 已占用。SDK 可按需向原目标盘调用 `GetChunkInfo`，结合当前 UID、容量、阶段、健康状态、EOF 和上层仍然有效的创建决定，选择是否采用该实例。[Create 实现](../../src/chunkserver/local_chunk.cc) · [SDK 契约](../publish/sdk.md)

在 `/data00` 的 SPDK AIO 测试中，对一个已经写入数据、容量为 8 KiB 的 Chunk 分别以 8 KiB 和 16 KiB 重发 Create，两次均返回 `AlreadyExists`，原 UID、容量、EOF 和数据逐项核对一致。删除并查到 `NotFound` 后，重发原来的 8 KiB Create 得到新 UID，EOF 为 0。SDK 应只在原创建决定仍然有效时重试。如果业务要求删除后保持缺失，上层需要在删除前排空先前发出的 Create。停止新的重试时，已经在途的请求仍可能到达。

### 同一个超时对 SDK 意味着什么

下表使用公开 C Client 发出请求。两处 journal 注入分别在写记录之前和写完记录、执行同步之前。进程被终止后在同一张 SPDK AIO 镜像上重启。每次另有一个独立 Chunk 作为数据对照。[实测结果](../../tests/chaos/results/2026-11-22-instance-footer/acceptance.json)

| 故障点 | Create 收到 IoTimeout 后 | Delete 收到 IoTimeout 后 |
|---|---|---|
| journal 尚未写记录 | 重启查不到 ID | 重启后原实例仍可读，内容相同 |
| 记录已写出，同步未确认 | 本次重启恢复出空 Writable | 本次重启恢复出 Deleted，原实例拒绝读取 |
| Deleted 已持久化，仅回收 spdk blob 超时 | 不适用 | 随即查询就是 Deleted，当场读取返回 ChunkDeleted，重启结论相同 |

SDK 若把超时副本当作仍可用，再退役另一个副本，可能使实际可读副本数低于放置要求。反向把超时算作已删除，也可能留下仍可读的实例并错误计算回收空间。创建超时后换新逻辑 ID 重试可能留下额外的实例。当前应在原目标盘查询，journal 隔离期间等待回放。Delete 重试始终保留原 UID。当前实现分别表达写 journal 前失败、提交未确认和逻辑删除成功。后台物理回收有独立的 journal 记录，Append 同时校验已缓存的本地 UID 和预期 EOF。[当前契约](../publish/sdk.md)

## 修正前的三项复现

本次用公开 SDK 和 SPDK AIO 检查破坏性操作的实例校验、生命周期回执和 footer 恢复隔离。普通 Append 成功表示设备完成 direct I/O，Seal 成功才包含数据和 footer 的持久化屏障。以下三个结果均在进程故障或正常请求中观察到。[SDK 契约](../publish/sdk.md) · [本次 SPDK AIO 观测与版本指纹](../../tests/chaos/results/2026-11-22-single-node-review/acceptance.json)

| 优先顺序 | 复现场景与对调用方的影响 | 建议改动及验收 |
|---|---|---|
| 1. 按实例执行破坏性操作 | 在同一盘上整块修复并发布新 UID，逻辑 ID、封存版本与内容都相同。新实例 12,263 字节全量读回正确。此时投递原本针对旧实例的操作，带旧 UID 的 Seal 返回 `Conflict`，仅凭逻辑 ID 的 Trim 却成功，新实例被裁掉的页读出 `CrcFailed`。随后 Delete 也成功，余下数据读出 `ChunkDeleted`。显式删除再创建也复现了这个问题。 | 供后台清理使用的 Delete、Trim 要带上该任务观察到的本地 `unique_id`，在同一 Chunk 的互斥修改段里核对，再写 tombstone 或 discard。上层若要对当前逻辑 Chunk 生效，应显式发出这样的决定。以修复换实例和删除重建两组用例验收，旧请求返回 `Conflict`，新实例全量字节和 EOF 均保持正确。[公开接口](../../include/kytestore/chunk_sdk.h) · [本地 Delete 与 Trim](../../src/chunkserver/local_chunk.cc) |
| 2. 区分生命周期提交结果 | Create 和 Delete 均在 journal 写出前、记录写完后执行同步前分别注入超时，公开 SDK 四次都返回 `IoTimeout`。重启后，Create 分别为 `NotFound` 和空 Writable，Delete 分别为旧数据可读和 Deleted。另一组在 tombstone 已提交后仅令物理删除报超时，SDK 同样返回 `IoTimeout`，当场查询已是 Deleted。 | 能确定未提交时报告原始原因。journal 可能已提交时报告 `OutcomeUnknown` 并保留原因，允许回放后查询。已提交删除而仅余回收时，向调用方报告逻辑删除已经完成，将物理回收交给现有 maintainer。验收覆盖这五种返回，以及 journal 隔离期间 GetInfo 明确报告 `JournalUnavailable`。[journal 写入与同步](../../src/chunkserver/chunk_journal.cc) · [已有的查询隔离测试](append-retry-and-journal-status.md) |
| 3. 启动恢复隔离到 Chunk | 仅挂住一个 Sealed Chunk 的 footer 读取完成回调。进程存活，持续 4 秒的 40 次 TCP 探测均无法连接，同盘第二个健康 Chunk 也无法服务。解除注入并重启后两份数据均逐字节正确。启动要等所有扫描协程退出才开 RPC，重试只处理已经返回的错误。 | 先验证盘身份并回放权威目录。为尚未完成检查的 Chunk 提供可重试状态，验证完成的 Chunk 在有空余 IO 配额时可以服务。给挂起探测设置数量上限，DMA 和回调上下文保留到实际完成或设备安全停止。验收时只挂一个读，要求健康 Chunk 可读写，随后送达的回调可安全收尾。数据 IO 仍由原 RTC owner 执行。[服务启动](../../src/service/chunkserver_host.cc) · [恢复协程](../../src/chunkserver/chunk_recovery.cc) · [SPDK 回调等待](../../src/chunkserver/spdk_chunk.cc) |

## 与控制面联调和生产运维前的其他工作

| 时机 | 缺口与实际影响 | 最小改动与验收 |
|---|---|---|
| **内部覆盖写（已完成）** | 原始字节覆盖 RPC 已收回，Append 保护已确认前缀。 | 正式修页从权威源取数，请求范围须包含在本地已记录的坏页内。参见[修复契约](../publish/replica-repair.md)与[回归用例](../../tests/ut/chunk_repair_test.cc)。 |
| **跨节点写者交接前** | 连接已经核对 node_id 和 disk_id。若写者交接允许旧写者的请求仍在途，两个写者仍可能持有同一个实例与相同的预期 EOF。 | 在引入此类写者交接时，由控制面签发、由 CS 验证写者代次。验收时让旧写者和新写者访问同盘同实例的同一 offset。[请求协议](../../include/kytestore/protocol/chunk_rpc.h) · [当前目标绑定](../publish/sdk.md#target-binding-and-reconnection) |
| **开启自动副本补齐前** | **按盘分页的副本清单与对账。** 有 GetInfo、内部目录游标和 InstallReplica。Meta 心跳携带节点、盘和会话。一个应存在却从未安装的 Chunk 不在本地表内，本地巡检无法发现。 | 增加限流的内部清单接口，返回本地实例、阶段、健康状态、EOF、可读上界和生命周期序号。绑定盘和扫描轮次，扫描结束后与放置清单对照，点查复核再安装。普通 Append 不产生生命周期序号，活跃尾长须单独观察。[目录游标](../../include/kyte/local_chunk.h) · [心跳接口](../../include/kyte/chunkserver_membership.h) |
| **满盘自动运维前** | **数据盘与元数据盘的保留空间、盘级读写健康。** 已有 ENOSPC 分类与 IO 超时观测。整块替换在发布前需要旧实例和新实例共存。当前没有按两类盘剩余空间区分 Create、修复与回收的准入，也缺少空闲盘端到端的写入、flush、回读探针。 | 先上报两类剩余空间和持续故障，再按水位限制新分配、为关键维护保留空间。在接近满盘时验证仍可 Seal、Delete 或明确拒绝新建，同时健康数据可读。[SPDK 分配](../../src/chunkserver/spdk_chunk.cc) · [维护调度](../../src/service/chunkserver_host.cc) |
| **单机长期运行与修复效率** | **巡检覆盖和坏页范围扩展。** 前台持续繁忙时健康巡检会让出，完整巡检周期没有上界。两页相邻损坏、仅一页被前台读到时，实测第一次局部修复失败，第二次整块替换成功，UID 改变。24,525 B 全量回读一致。 | 先暴露距上一轮完整巡检的时间。局部修复在相邻页发现明确 CRC 错误时记录页号，合并范围后有限次重试，再用整块替换兜底。用同一场景测修复字节数、健康前缀和 UID。[选取策略](../../src/chunkserver/chunk_scrubber.cc) · [相邻页检查](../../src/chunkserver/chunk_repair.cc) |

损坏通知已有三个具体入口。前台读与巡检可以记下本地坏页，SDK 收到可信的 offset 不匹配回执后可以按 UID 和 EOF 请求只读，内部 Quarantine 可以按拓扑版本和本地 journal 序号隔离副本。当前缺少把这些变化按盘批量交给 MetaServer 的入口。第一版可复用清单对账，把有变化的副本优先送检；上层对某范围的怀疑应携带来源和版本，再由 CS 校验或执行明确的隔离裁决。[条件只读](../../src/chunkserver/local_chunk.cc) · [条件隔离](../../src/chunkserver/chunk_repair.cc)

单盘上线还需要在目标规模测量冷启动用时、满盘回收和修复期间的前台 P99。按 8 TB、128 MiB 逻辑 Chunk 估算，预分配的理论上限约为 5.9 万个。已有 11 月 22 日的两轮同机 SPDK AIO 基线中，128 MiB + 19 B 的整块副本替换达 26.52–27.78 MiB/s，前台 4 KiB Append 的 P99 从单跑时的 0.920–0.945 ms 升至修复时的 1.553–3.635 ms。两轮使用共享文件系统，128 MiB/s 是修复带宽上限。此次复审覆盖进程重启和注入故障，物理设备断电属于独立验收。[容量估算](chunk-model.md) · [性能记录与环境](../benchmarks/2026-11-22/replica-repair.md)

现有 4 KiB header、带 CRC 和写序的数据页、footer 与 journal 足以支撑上述本地契约。本轮发现的问题集中在谁有权改数据、怎样找出缺失副本、坏盘怎样继续回收。独立 Sync/durable_end、回收站恢复、其他布局或 redo 各自有不同前提，当前约定的追加与封存语义可以继续使用。[当前布局](../publish/chunk-layout.md)

## RepairWrite 和正式修页的边界

2026-11-21 的定向测试发现，原内部 RPC 可以把已确认的 `ABCDEFGH` 改写为 `ABxyEFGH`，两次读取都通过 CRC，EOF 始终为 8。这说明仅校验字节完整性无法约束修改者。[当时的测试记录](../../tests/chaos/results/2026-11-21-sdk-layers/acceptance.json)

2026-11-22 已将原位修页统一到 `Repair(Pages)`。调用方提交逻辑 ID 和页范围，CS 固定自己的本地实例，校验持久化坏页记录，再从权威封存版本的副本或 EC 分片取数。部分修复同步回读后只消除对应范围。常规 Append 仍可使用 ChunkFS 的定点写更新物理尾页。[当前修复契约](../publish/replica-repair.md)

## expect_offset 与错盘路由

一台机器上的多个 CS 可以共用 node_id，各盘有自己的 disk_id。启动时会核对设备身份和所属节点。这里讨论的场景是两个 CS 都正常启动，上层想写盘 A，因地址映射过期或选错连接而将 RPC 发给盘 B。[磁盘身份检查](../../src/chunkserver/spdk_chunk.cc)

2026-11-21，旧协议下的双盘复现结果如下。

| 时点 | 盘 A | 盘 B | 调用方观察 |
|---|---|---|---|
| 建立两个副本 | Chunk 193，EOF = 0，本地 UID 为 A 的 UID | Chunk 193，EOF = 0，本地 UID 为 B 的 UID | 两块盘可以合法持有相同逻辑 Chunk |
| 将原定给 A 的 `Append(193, 0, "data")` 发往 B | EOF 仍为 0 | 本地条件满足，写入后 EOF = 4 | 成功回执携带 B 的 node_id、disk_id、UID 和起点 0 |
| 向 B 发送带 A 的 UID 的 Seal | 未收到请求 | 比较本地 UID 后拒绝 | `Conflict` |

当时的请求帧保护 `chunk_id`、起点和数据，连接建立时没有预期目标身份。B 用它自己的 UID 编码数据页，帧 CRC 和磁盘 CRC 都可以正确。B 没有该 Chunk 时会返回 `NotFound`，EOF 不同时会返回 `OffsetMismatch`。这两项返回都取决于 B 的本地状态。回执可以供上层识别实际应答副本，此时写入已经发生。[请求帧](../../include/kytestore/protocol/chunk_rpc.h) · [两进程验证](../../tests/chaos/results/2026-11-21-sdk-layers/acceptance.json)

现有 `ReplicaAppendTask` 能发现两份成功回执来自同一节点。它检查回执之间的身份是否重复，入参里没有期望的副本清单。如果收到的是另一个节点的有效回执，判断它是否属于本次放置仍需要上层提供目标身份。[副本回执裁决](../../include/kytestore/blob/replica_append.h)

从 wire v10 起，每次建连都会核对目标。上层从放置结果提供 `(node_id, disk_id)`，CS 在握手阶段拒绝错盘，后续业务复用这条连接。连接或普通请求连续失败会触发同一逻辑盘的地址重查，握手发现错盘则立即重查。只指定地址的单机测试可在首次打开时发现身份并固定到 handle。双盘用例令两个进程共享 node_id、同 Chunk 同 EOF，核对重连前后两盘的数据。[连接契约](../publish/sdk.md#target-binding-and-reconnection) · [SPDK AIO 用例](../../tests/chaos/target_binding.py)

## 验证范围

wire v11 和 C ABI v4 的两套 Release 构建分别通过 53 组（开启故障注入）和 50 组（关闭故障注入）UT。安装后的纯 C 与 C++17 调用方通过独立进程重启测试。完整 SPDK AIO chaos 使用 seed 22644，212.817 秒完成 50 类场景、109 项观测。另用两台本机 CS 验证整块替换与同 ID 重建后的旧 UID，用五个独立镜像验证生命周期超时结果。[本次验收及构建指纹](../../tests/chaos/results/2026-11-22-instance-footer/acceptance.json)

2026-11-22 对当时工作区重跑开启故障注入的统一 UT，53 个用例组全部通过。完整 SPDK AIO chaos 使用 seed 22637，198.703 秒内完成 49 类场景、105 项观测。其验证了前台单笔 IO 挂起且有剩余 IO 配额时，其他 Chunk 仍可读写。上表另用独立镜像和公开 Chunk SDK 检查生命周期回执、修复后的旧请求与启动恢复挂起，发现了常规矩阵未覆盖的行为。[本轮结果、复现步骤与二进制指纹](../../tests/chaos/results/2026-11-22-single-node-review/acceptance.json)

定向验证使用独立的 `/data00` SPDK AIO 镜像、两个 CS 进程和已知输入数据。邻页测试只向前台读取第一个坏页，随后观察后台计数、最终 UID 和全量数据。位置测试分别比较两台 CS 的 EOF，删除测试在同一 ID 已取得新 UID 后重发操作。实测范围为进程退出、重启和软件 IO 故障，整机断电与真实跨机控制面的验证留在各自验收阶段。[定向观测与构建指纹](../../tests/chaos/results/2026-11-21-sdk-layers/acceptance.json)

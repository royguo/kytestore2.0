# 单机 Chunk API、并发与异常语义

本页描述 2026-11-22 工作区实现。直连入口为 `kytestore::Sdk::Chunks()` 或 `kytestore::ChunkSdk`。C ABI、ClientCore、
ChunkServerClient 仍称 Client。磁盘模型见 [Chunk model](chunk-model.md)。

## 统一状态码

[status.h](../../include/kytestore/c/status.h) 是 C、Client C++、wire v11、LocalChunkStore
共同的状态值来源。C 返回 `kytestore_status_t`；SDK 返回 `{code, message}`。
成功为 0，C error message 为空；失败消息通常包含小写状态名与上下文，OOM 回退允许空消息。
程序按 code 分支，不能解析可能截断的 message；`kytestore_status_name` 提供稳定名称。

| 状态 / 值 | 精确定义与处理 |
|---|---|
| `ok` / 0 | 操作完成。Append 在 direct IO 完成时确认，设备的易失写缓存可能仍有数据。Seal 等待数据、footer 和生命周期记录持久化后确认。多页写遇到故障时可能部分生效。 |
| `invalid_argument` / 1 | 无效参数、配置、指针或 Trim 对齐；调用方修正请求 |
| `not_found` / 2、`already_exists` / 3 | 目录中查无该 ID，或 Create 遇到仍被 Writable、Sealed、Broken 对象占用的 ID |
| `conflict` / 4、`out_of_range` / 5 | 未决写暂停新的追加。封存请求与既有决定或实例不符返回 Conflict。维护操作超出合法范围时返回 OutOfRange。 |
| `corruption` / 6 | 元数据、身份或恢复输入损坏；数据页 CRC/格式使用 22/23 |
| `io_error` / 7 | 设备、文件或元数据 IO 失败。Append 无法排除部分提交时使用 OutcomeUnknown 并携带此原因。 |
| `busy` / 8 | 客户端队列、字节预算、服务端准入或可用句柄不足，Trim 正在排空读者，或 Create 遇到删除/回收中的 ID。可以退避重试 |
| `closed` / 9 | handle 已 Shutdown/SDK 未 Open；新请求没有发送 |
| `deadline_exceeded` / 10 | Client 在发送前过期，或 Server 在用户数据写入开始前拒绝过期写入。Read 在存储侧过期且错误帧完整送达时返回此码，交付零字节，可重试 |
| `unavailable` / 11 | 请求尚未发送时连接不可用 |
| `outcome_unknown` / 12 | 已发出的任意 RPC 在收到完整响应前断连。修改请求超时或收到无法验证的响应也使用此码。读可重新发起，修改先核对结果 |
| `internal` / 13 | Client 内部异常；消息仅供诊断 |
| `offset_overflow` / 14 | offset 超过有符号存储地址范围 `INT64_MAX` |
| `length_overflow` / 15 | length 或 offset + length 超过 `INT64_MAX`；与逻辑 EOF、容量和单次 RPC 大小分开 |
| `offset_mismatch` / 16 | expect_offset 与本地 EOF 不符。本次未写入，返回本机 EOF 与实例标识，保持健康状态与 journal 序号。 |
| `read_past_end` / 17 | 精确读取超出当前 observed size；失败不返回一个看似成功的短读 |
| `chunk_capacity_exceeded` / 18 | EOF ≤ capacity 时起点大于 capacity，或 EOF > capacity 时试图继续扩展。整笔拒绝。单笔允许从阈值内或恰在阈值处跨过一次 |
| `chunk_sealed` / 19 | Sealed Chunk 拒绝 Append，包括空写 |
| `chunk_broken` / 20 | broken_readonly 拒绝写入，broken_not_available 拒绝数据读写。GetChunkInfo 提供具体状态，Delete 可清理对象 |
| `chunk_deleted` / 21 | 旧 Chunk 已删除，拒绝读写。Delete 可重试回收，回收完成后显式 Create 可创建同 ID 的新空 Chunk |
| `crc_failed` / 22 | RPC 请求/只读响应 CRC32C 不符，或磁盘页 CRC 不符；非零磁盘损坏/异常尾页会隔离 Chunk；Sealed 的全零内部完整页可能已被 Trim，只返回当前 Read 错误；网络失败不标记 Broken |
| `invalid_page` / 23 | CRC 可以正确，但 valid-size、padding 或页位置/预期长度不符；随后隔离 Chunk |
| `io_timeout` / 24 | 只读网络 IO 超时，或后端明确报告 IO 超时；后端写超时可能有部分效果。修改请求丢响应使用 12 |
| `no_space` / 25 | 后端 ENOSPC/EDQUOT。Append 确认没有修改数据时直接返回此码。可能部分生效时，返回 OutcomeUnknown 并携带此原因。 |
| `protocol_error` / 26 | 非法请求/只读响应版本、字段、关联或长度；修改响应不可信时使用 12 |
| `journal_unavailable` / 27 | 生命周期持久化失败后服务端已关闭正常访问；最初失败保留具体 IO 原因，后续请求返回 27 |
| `out_of_memory` / 28 | 已捕获的分配失败；不是进程级 OOM killer 的保证，也不能推导所有写失败均无副作用 |
| `unsupported` / 29 | 不支持的后端能力/协议操作 |
| `request_too_large` / 30 | Append/Read 超过 64 MiB，或单请求即使空闲也超过配置的总在途字节预算；不等于 Chunk 容量不足 |
| `metadata_limit_exceeded` / 31 | 新增目录/locator 超过记录或字节额度；该次 Create 未创建物理对象，已有 Chunk 不因局部配额被隔离；需要调整容量，不宜盲目重试 |
| `seal_needs_repair` / 32 | 已持久化上层封存裁决，副本需要修复才能达到该终点。回执和 GetInfo 提供本地进度，后台按损坏信息修复。 |

正常 handle 和合法指针下，先判断算术溢出，再判断 64 MiB RPC 硬限额；服务端检查
Chunk 可访问状态、expected offset、逻辑边界。多个参数同时错误时只返回首个检查结果。
EOF 处的零长度 Read 合法；EOF 之外的零长度 Read 仍越界。空 Append 仍检查状态和 offset。
Delete 和 Trim 都要求传入作出操作决定时观察到的本地 `unique_id`，重试沿用同一实例。只有 Sealed 接受 Trim。Trim 不改变逻辑长度，须按 4082 字节 payload 页对齐并保留最后数据页。
不保存 Trim 位图，应用跟踪废弃范围；读取这些范围允许零或 CrcFailed。Sealed 的全零内部完整页的 CRC 失败
不使其他范围不可读。SPDK write-zeroes 不释放预分配 cluster，整 spdk blob Delete 才释放物理容量。
当前 file/SPDK 实现均返回 CrcFailed；不再仅凭文件系统 hole 为缺失字节生成有效 CRC，防止异常
extent 丢失被当作用户 Trim 后成功返回零值。
冷打开或淘汰失败保留 `io_error` / `io_timeout` 等原始状态；有后端证据表明数据 IO 尚未开始时，
保持原有健康状态。已提交且结果未知的 Append 保留已确认前缀和未决范围。明确的介质读取失败、数据 CRC 或页序错误分别记录相应的健康状态和损坏范围。

单次 Append/Read 的 soft limit 为 **16 MiB**，hard limit 为 **64 MiB**（67,108,864 字节）。
边界值包含在内：16 MiB 不告警；大于 16 MiB 到 64 MiB 正常准入并稀疏告警；
大于 64 MiB 返回 RequestTooLarge，不分配大缓冲、不发送、不拆分。
限额指用户数据，不包含 RPC header 或磁盘页格式开销。公开常量位于
`kytestore/c/io_limits.h`；必填 expect_offset、Read、ReadInto、分配式 Read 使用同一规则。
Trim 的范围不受 payload 限额约束，但仍检查整数和 Chunk 边界。

Client RPC 层和 Server 分别使用 `LOG_EVERY_N_SECONDS(WARNING, 30, ...)` 提示大 IO，
包含实际字节数、Chunk ID、16 MiB soft / 64 MiB hard limit。每个调用点独立限频，
不会逐请求格式化或打印。服务端 admin stats 另暴露 `large_io_requests` 与 `rpc_crc_failures`。

## 停机、丢失与对账

真实盘满时，如果部分批次已经提交，SDK 收到 `OutcomeUnknown` 和底层 `NoSpace`。任务停在已确认的 EOF，由上层裁决保留哪一段；同一 offset 的盲目重试不能证明已写入的数据。[历史盘满实验](append-retry-and-journal-status.md)

`GetChunkInfo` / `kytestore_chunk_get_info` 返回 ID、observed size、创建时的 capacity 和 preallocate、五种状态、
seal time、lifecycle chunk_journal_sn、recovery flags。目录可用时，已知 Broken/Deleted 也能查询。生命周期 journal 故障使节点停止数据服务时，对任何 ID 的 GetInfo 都返回 `JournalUnavailable`。完成重启回放后，查询反映已恢复的目录状态。
`KYTESTORE_RECOVERED` 表示该记录经过本次启动恢复，`KYTESTORE_TAIL_ROLLED_BACK`
表示本次恢复观察到的 EOF 小于快照记录的 EOF。`KYTESTORE_WRITE_RECOVERY_REQUIRED`（位值 4）表示运行中追加或 Seal 的物理结果待确认。
GetChunkInfo 返回已发布长度和最新 journal 序号。未决 Append 保存在持久化元数据中，进程重启后仍可查询；Recovered 和 TailRolledBack 描述本次启动。
状态为 Broken 时，`KYTESTORE_RECOVERY_RETRY_PENDING`（位值 8）表示后台会复查该 Chunk。复查目标由 journal 和 `chunk_meta_checkpoint` 持久化，重启后仍可查询。复查期间允许对已知范围发起 Read，按页验证，写入返回 ChunkBroken。等待下次复查期间允许 Delete，正在复查同一 Chunk 时 Delete 返回 Busy。

| 场景 | 当前行为 |
|---|---|
| 发送前队列已满/过期 | Busy / DeadlineExceeded，确认本次业务修改未发送 |
| 请求已发出，停机或普通断网导致响应不完整 | 所有操作均返回 OutcomeUnknown。Read/GetInfo 可重新发起，修改操作记录 Chunk/offset/length 后对账 |
| 追加时空间用尽 | 返回 NoSpace。能确认尚未提交数据，或回读首批页确认旧尾页与追加区均未变时，可按原 offset 重试 |
| 已提交的数据 IO 结果无法确认 | 返回 OutcomeUnknown 和底层 cause_code。在 journal 持久化已发布 EOF、旧尾页证明和可用的未决请求摘要，保持原健康状态与可读前缀。上层的封存决定处理该后缀。 |
| 前台 spdk blob 报错 | 明确的数据写入前拒绝返回原始错误。已提交的 Append 返回 OutcomeUnknown。读取时确认设备故障隔离实际失败的对象为 BrokenNotAvailable。 |
| 扫描 Writable 遇到物理全零页 | 以该页起点作为 EOF，保持 Writable。若 EOF 小于快照记录，设置 TailRolledBack |
| 扫描 Writable 遇到非零坏页 | 持久化 broken_readonly。继续确定本地范围，下次 Read 触及坏页时返回 CrcFailed 或 InvalidPage，完好页仍可读取。恢复扫描或一次 Read 已取得的相邻有效页写序号下降时，读取上界止于异常页起点。单页 Read 只校验该页 |
| 文件或映射缺失、映射重复、Chunk header 身份或物理几何不符 | broken_not_available，拒绝数据读写 |
| 仅 footer 损坏 | broken_readonly，使用 journal 的 Sealed 长度或从 Writable 数据页恢复的范围。逐页校验返回数据 |
| journal 仍为 Writable，物理 footer 已经有效 | 先等待覆盖数据和 footer 的文件或设备同步完成，再同步 Sealed journal。GetChunkInfo 返回原长度和 seal time，Append 返回 ChunkSealed |
| Deleted 已提交，物理删除持续失败 | 启动保留 Deleted，其他 Chunk 可服务。目标读写返回 ChunkDeleted，同 ID Create 返回 Busy。后台自动重试，物理回收成功后允许显式 Create 新对象 |
| 单个 Chunk 恢复读返回 IoError 或 IoTimeout | 启动最多尝试三次，耗尽后持久化 broken_readonly 和原目标状态，健康 Chunk 继续上线。后台校验成功后同步新的生命周期记录，再恢复服务 |
| 恢复时 FD/内存不足、共享元数据或回滚写入、同步失败 | 启动失败并保留原错误，恢复资源后重新启动 |
| 前缀损坏而尾部有效 | 启动快速恢复可能未发现；触及坏页的每次读取返回 CrcFailed / InvalidPage，其他通过校验的范围可读。单个请求遇错时交付零字节 |
| 生命周期 journal 失败或损坏 | 运行时停止正常访问；启动时校验失败则不发布一个猜测的目录 |
| Deleted 已物理回收且释放记录已同步 | GetChunkInfo、Read、重复 Delete 都返回 NotFound。同 ID 可以重新 Create，得到长度为 0 的 Writable Chunk。重启及从上一代 `chunk_meta_checkpoint` 回退重放保留该语义 |

没有逐 Append WAL、ACK ledger 或 request-id 去重，所以无法总是区分“从未写入”和
“已 ACK 但停机后丢失”，也无法通过 GetChunkInfo 证明 exactly-once。
observed size 可能包含未收到 ACK 的写入；断电后也可能失去曾 ACK 的尾部。
常规 Append 的 direct IO 完成时，设备仍可能持有尚未持久化的尾部数据。整机断电后通过数据页恢复实际 EOF。
前台将 Writable 封存时，先等待数据和 footer 的持久化屏障，再同步 Sealed 记录。
重启后，文件后端对从 Writable 推断出 Sealed 的 Chunk 先做 `fdatasync`。该文件的同步连续三次返回 IO 错误时，记录 Broken 和待复查目标，再开放健康 Chunk。后台重新验证 footer、同步数据文件并提交 Sealed 后，Seal 才能返回成功。持久化 SPDK 后端在加载 Blobstore 前统一执行设备 flush，失败时停止挂载。[恢复流程](lifecycle-recovery.md)
需要更强语义的上层自行保存请求身份并对账，本阶段不加入昂贵的强提交协议。
服务端从收帧开始使用单调时钟计算请求期限。已提交 IO 仍由原 owner 等待真实完成。停机统一关闭 RPC 连接。已发出的请求在响应头、响应体或 ReadInto 接收途中遇到 EOF/reset 时均返回 OutcomeUnknown。完整错误帧保留服务端状态码；只读本地等待到期仍为 IoTimeout。读失败时有效交付字节数为零，借用缓冲可能被部分填充，调用方应丢弃其内容。修改操作核对原 offset 的实际内容后再决定是否补写。底层仍持有的 DMA 页、spdk blob 和回调随请求保留到完成。

standalone Server 的 C++ 堆、Photon 栈和 SPDK 外部预留现共用总预算，默认 1 GiB；
与请求准入的工作量预算分开。Read OOM 释放资源且不隔离 Chunk；修改途中抛异常时停止
store 正常访问，后续返回 JournalUnavailable。已提交 journal 的目录发布失败会禁止日志
轮转。具体计费、空错误消息及 RSS 边界见 [内存预算](memory-budget.md)。

## SDK 裁决与权威封存

上层的内部 `ReplicaAppendTask` 接收同一请求、不同节点的回执。All 策略要求全部成功，Majority 要求过半成功，每一份都要确认相同起点和请求长度。若三副本两成功一失败，All 保留上一次已确认 EOF，Majority 推进到这一笔的结束位置。任务给出需对账的标志。上层持久化决定后，将同一 `(final_size, revision, seal_time)` 配上各自的本地 `unique_id` 发给副本。用既有 Append 回执或 GetInfo 获取本地身份。SDK 的任务游标只保存在进程内。

| 副本状态 | CS 行为 |
|---|---|
| 本地可信 EOF 大于目标 | 持久化目标，将用户 Read 和副本导出裁到目标。最后一页完整校验，仅返回逻辑前缀。 |
| EOF 等于目标 | 写 footer 并同步，发布 Sealed。恢复会继续已持久化的封存。 |
| 本地有结果未知的 Append | 在接受其扩展前核对完整请求摘要、页 CRC、写序和共用尾页的原前缀。能够验证整笔数据时可直接完成。 |
| 可信 EOF 小于目标 | 持久化 MissingSuffix 并返回 `SealNeedsRepair`（32）及本机 EOF，提供已验证的前缀。后台从同 revision 的 Sealed 源补齐、回读校验并发布。 |
| 同一决定再次到达 | 返回当前完成或待修复的结果。不同决定或退役实例返回 Conflict。 |

上层的最终长度必须覆盖已经向用户确认的连续前缀。无可信回包时保存此次尝试的 offset 和内容，不把另一副本的长度当成本次数据已经提交的证明。[修复与巡检](chunk-repair.md)

## 多 Chunk 调度与单 Chunk 写入

一个 handle 只创建一个私有 OS/Photon owner，使用有界数量的持久 RPC channel。
普通调用线程通过有界队列提交借用的 buffer；owner 用 eventfd 等待唤醒，执行 RPC 时不持有
OS mutex。各 lane 在同一 owner 协程调度，第一次使用时建立额外连接。
不同 Chunk 可以同时推进。同 Chunk 的 Create/Append/Trim/Seal/Delete 在 Client 和 Server 分别串行。没有每 Chunk 常驻线程、连接或永久 mutex；服务端锁只覆盖正在执行/等待的操作。

Read/GetInfo 不占写锁。Read 读取进入操作时已发布的长度，必要时快照旧尾页；并发 Append
未完成的长度不可见。Trim/Delete 排空已有读者后再回收物理页。并发调用的先后顺序按
实际入队/执行定义，不能用普通线程启动时间推导顺序。

同一个 Read 的冷句柄等待、周转 DMA、IO 槽和后续批次共用收帧时建立的截止时间。队列里的读过期后归还其资源。已经提交给设备的 IO 由原协程等到真实完成，再归还 DMA 和句柄。迟到的结果按错误应答，调用方可重新读取。

写任务持有下一次请求的起点。已知新 Chunk 从 0 开始，接管旧 Chunk 时先从权威写者或节点查询。

```cpp
kytestore::ChunkAppendTask task(id, starting_offset);
auto first = task.Write(sdk, first_payload);
if (first.ok()) {
  auto second = task.Write(sdk, second_payload);
  // Each success receipt includes the assigned offset, node ID, disk ID and local instance ID.
}
```

独立调用使用 `chunks.AppendChunk(id, expect_offset, data)`。任务只在成功回执后推进。遇到 `OffsetMismatch` 或 `OutcomeUnknown`，任务保留上次确认的 offset，等待上层核对后显式调用 `ResumeAt`。任务属于单个写者。CS 对稳定的 EOF 可以在校验请求头后先回错，再排空正文以复用连接。前面还有同 Chunk 写者时，以写锁内复核的结果为准。

`server_replied` 表示完整回执通过 CRC。`expect_offset` 和 `request_length` 属于原 SDK 调用，`rpc_expect_offset` 和 `rpc_length` 描述实际聚合请求。成功返回 `assigned_offset`，错误时该字段为 `UINT64_MAX`。`observed_eof`、`unique_id`、`node_id`、`disk_id` 和 `request_tag` 可用于对账。`cause_code` 保存服务端已知的底层原因，网络断连且无可信回执时为 0。

Client 仅聚合同一 Chunk 的连续 expect_offset。
聚合目标最多 64 个片段、总计不超过 4 MiB，使用 writev 引用原 buffer，不拼接 payload，
没有人为等待凑批的定时器。不同操作或不连续 offset 是聚合边界。
4 MiB 仅是凑批目标，单个大于 4 MiB 的合法调用直接独立发送，不继续凑批。
一组 RPC 使用组内最早 deadline，子请求共享该次 RPC 的结果和超时预算；后入队请求
可能随整组更早失败。发送前的 DeadlineExceeded 仍表示本次追加没有发送。
服务端在写数据前拒绝跨容量阈值的聚合包。Client 只对此类明确的整组拒绝拆分重试，逐笔返回实际起点。多个连接在 CS 的同 Chunk 写锁内比较 EOF。

Append 回执由整帧 CRC 保护。内部页修复的条件见[副本修复](../publish/replica-repair.md)。

其他节点通过内部 Client 传入逻辑 `chunk_id`、修复类型和页范围。目标 ChunkServer 接单时固定本机损坏实例，源节点打开时固定自己的实例和 EOF。成功回执报告目标 `unique_id`、已校验的字节数以及是否切换实例。对之前 Append 观察结果进行条件隔离的 `MarkReadOnly` 仍需比对 UID 和 EOF。[副本修复契约](chunk-repair.md)


options v2 默认 2 个 channel、64 个片段；可设 channel 1..64、batch 1..64。
队列默认最多 256 请求、256 MiB 保守预留；预留量为 `8192 + 2 * payload_length`，
包括准备缓冲区、排队和正在执行的请求，不等于 RSS。单请求超过总预算返回 RequestTooLarge；
能容纳的请求因其他在途请求占用而暂时不足才返回 Busy。默认预算能接纳一次 64 MiB IO。上限是 65536 请求；建议按队列延迟与工作负载调整，
不以不断增大队列代替背压。大 IO 的最优连接数与设备相关，见 [实测](../benchmarks/2026-11-17/single-node-performance.md)。

## 输出与生命周期

- 原 C `kytestore_chunk_read`：精确读取，失败时 caller buffer 保持原样，`bytes_read=0`。
- 新 `kytestore_chunk_read_into` / SDK `ReadChunkInto`：直接接收到借用目的 buffer，失败时
  `bytes_read=0`，buffer **可能已有部分数据，必须丢弃**。两者都不把网络短读当成功。
- SDK `ReadChunk`：调用 `kytestore_chunk_read_allocated`，先预留 count/bytes，再在调用线程
  回调调整最终字符串尺寸，直接接收并验 CRC；同尺寸重复 Read 复用已有缓冲，避免重新清零。
  失败输出为空。输入/输出在调用返回前不能被其他线程访问。
- `kytestore_chunk_read_allocated`：分配回调最多一次，零长度不调用；回调返回 NULL 为
  OutOfMemory，不得抛异常或重入同一 Client。分配失败、超时、关闭和排队失败都会释放预留。
  Shutdown 等待准备中的请求；回调执行时不持有桥接 mutex。
- 输入、输出和 assigned-offset 指针在同步调用返回前必须有效；输入不能被同时修改。
- timeout 从提交时开始，默认 5 秒、范围 1 微秒到 60 秒。已发出的请求等待 owner 收尾后
  才释放调用方 buffer。Shutdown 可与调用并发，拒绝新请求并排空旧请求；Close/析构/Open/move
  必须先停止并等待其他调用。该同步 API 不应在外部 Photon owner 内作为非阻塞 API 使用。

## Client ABI 与 RPC 协议

C Library ABI 为 4，ELF SONAME 为 `libkytestore_client.so.4`。GetInfo V5 含本地 unique_id、封存目标与最多八个坏页区间。C 调用方初始化 struct_size 和 version。

当前 RPC 为 wire v11（magic `0x4b5954450000000b`），Client 与 Server 同步部署。每条 TCP 连接须先用 BindTarget 确认挂载盘的 node_id 和 disk_id，再收发业务请求。数据页及 footer 为 V7，chunk_op_journal 和 chunk_meta_checkpoint 体为 V13。版本不匹配返回错误。生命周期日志积压的准入与恢复规则见[生命周期恢复](lifecycle-recovery.md)。

内部 SealAt 的参数为 chunk_id、expected_eof 和 seal_time。目标与本地 EOF 相符时封存，重复同一目标返回成功并保留首次 seal_time。请求短于或长于实际 EOF 均返回 OffsetMismatch 和本机实际值，Chunk 保持原状。修改结果不确定时，调用方查询 GetInfo。部署方可用实际 EOF 对照各个副本。[副本修复和安装](chunk-repair.md)

## 整帧 CRC32C

固定 header 为 56 字节，7 个 big-endian uint64：

| slot | 请求 | 响应 |
|---|---|---|
| 0 | magic/version | magic/version |
| 1 | source 高 8 位，opcode 低 8 位，bit 8 标记聚合 | status |
| 2 | Chunk ID | Append 回执前缀字节数。其他操作为 0 |
| 3 | Append 必填 expect_offset、FinalizeSeal 最终长度，或对应操作的参数 | Append 成功起点、FinalizeSeal 完成或需修复时的实际 EOF |
| 4 | Append 正文长度、Read 请求长度或 Create 预分配标志 / MarkReadOnly 比对的 unique_id | response body 长度 |
| 5 | correlation ID | 回显 correlation ID |
| 6 | 低 32 位为整帧 CRC32C。Append 高 32 位另存独立 header CRC32C | 整帧 CRC32C |

SealAt（opcode 13）在 slot 3、4 分别传 expected_eof 和 seal_time。FinalizeSeal（opcode 15）的 24 B 请求体依次携带 revision、seal_time、本地 unique_id。Quarantine（opcode 14）在这两个位置传逻辑 revision 和本机观察到的 chunk_journal_sn。

Append 的成功与错误响应都有前缀。前四个大端 uint64 依次是 Chunk ID、observed EOF、unique_id、名称与原因字段。第四个字段低 32 位是节点名长度，高 32 位是 cause_code。其后为节点名和磁盘 ID 的原始字节，错误文本在前缀之后。MarkReadOnly 的 opcode 为 9，按实例和 EOF 比对后同步生命周期日志。

CRC 为 `CRC32C(header 将整个 slot 6 置零 || payload)`，覆盖完整序列化头及正文。
空正文也校验 header，GetInfo 正文为 240 字节，包含 EOF、容量、阶段和健康、seal time、journal 序号、恢复标志、预分配、可读上界、封存决定、损坏原因、实例 UID 与八个页段槽。字段顺序见 FrameCodec。所有响应，包括错误响应，
都带 CRC；错误正文最多 4096 字节，避免小请求被巨型错误响应绕过预算。

Client 在聚合及 offset 确定后对 iovec 增量计算，无 payload 拼接。Server 的顺序为：
读固定 header → 结构/整数/硬限额检查 → 按字节准入 → 收到最终缓冲并增量 CRC →
比较 CRC → ChunkFS。限流拒绝时不验证 body CRC，用有界 scratch 排空或关闭连接。
尚未通过 CRC 的长度只能在硬限额及预算检查后用于分配。

请求 CRC 失败不执行存储、不标记 Broken，返回可校验的 CrcFailed，并关闭连接避免帧错位。
Client 收到可关联的明确拒绝时保留 CrcFailed；只读响应 CRC 失败也返回 CrcFailed，丢弃输出。
修改响应 CRC 失败、关联失败或断连仍是 OutcomeUnknown，不推导没有执行、不自动重放。
RPC CRC 失败单独计数，不混成磁盘服务错误使全局 IO 限流误收缩。

现有 CRC32C 改为运行时选择 SSE4.2 三个独立累积器，使用预计算 GF(2) 位移表合并，
减少指令依赖链；不支持硬件时走 portable 实现。参考向量、不同初值/对齐、分块边界、
增量拼接和 64 MiB 数据做差分验证。网络接收单段最多 256 KiB，CRC 和发送每处理约
1 MiB 在同 owner 内协作让出 CPU，deadline 包含校验耗时。没有将 CRC 交给另一个线程。

SDK Read 直接接收最终缓冲；Server Append 使用未初始化的最终接收缓冲，去掉一次清零。
SPDK DMA 批缓冲仍有界复用。TCP 内核复制、4082 字节 payload 与 4 KiB page 的封装/
解包复制、要求失败不改 buffer 的 C Read 复制仍存在，因此不声称全链路零拷贝。
整帧 CRC 完成前不写 Chunk 数据，接收缓冲的整个生命周期必须计入资源预算。

## 验证范围

受控 peer 验证跨 Chunk 同时在途、同 Chunk 单写、必填 expect_offset 聚合、容量安全拆分、
聚合丢响应、部分接收、超时及不重放；真实独立进程通过纯 C 和 SDK 完成读写与重启。
真实文件与 SPDK AIO 覆盖 16 MiB、16 MiB + 1、64 MiB 精确读写及内容验证，64 MiB + 1 拒绝；
原始 socket 覆盖坏 payload/header/CRC、错误版本、校验失败不写盘和准入先于 CRC。
受控 peer 覆盖响应损坏、Unknown 与 CrcFailed 区分、错误正文上界、分配前拒绝、
分配失败/超时释放预留、Shutdown 等待准备请求和不持有桥接锁执行分配回调。
三个 2 MiB 合法追加仍聚合为 4 MiB + 2 MiB；合法大于聚合目标的单请求独立发送。
文件和 SPDK AIO 故障注入覆盖 torn tail、坏 footer、丢失映射、prefix CRC 与后续 Broken；
实际 API 覆盖 errno 类错误、边界、状态和 observed size/恢复标记。
malloc bdev 多轮性能测试不是真实 NVMe 或掉电测试。各场景的环境和原始数据见[性能档案](../benchmarks/README.md)。

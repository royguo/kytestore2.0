# Blob SDK v1 接口定稿

本稿记录已确认的 v1 接口和分布式服务契约。应用用名称找到对象，用稳定的 BlobId 打开句柄，按 Blob 逻辑字节地址追加和读取。一个 SDK 实例连接一个集群，可供多个线程和句柄共享。当前 SDK 提供 ABI 6 门面，提供本地初始化、参数校验和完成通知，有效的分布式调用目前返回 `Unsupported`。[当前公开接口](../publish/sdk.md#blob-interface) · [读写路径与恢复](blob-sdk-and-metaserver.md)

## 公开方法

以下为 C++17 签名，均返回 `kytestore::Status`。其中 12 个方法属于 `Sdk`，6 个属于 `BlobHandle`。只有 Append 和 PRead 同时提供同步与异步方法。Sdk 实例的生命周期覆盖其打开的句柄，BlobHandle 可移动、禁止复制。

| Sdk 方法 | 成功语义和边界 |
|---|---|
| `Initialize(const SdkOptions& options)` | 拷贝一个或多个 MS 引导地址，在本地完成初始化。MS 尚未上线也能初始化。重复初始化返回 `InvalidArgument`。 |
| `CreateBlob(const BlobCreateOptions& options, BlobId& id) const` | 独占创建具名、零长度的对象，MS 原子提交对象和第一个名称后交付新 ID。同名返回 `AlreadyExists`。首次写打开时再建数据段。 |
| `LookupBlobId(std::string_view name, BlobId& id) const` | 从 MS 查询当前绑定。返回的 ID 可保存并交给其他进程。名称未绑定返回 `NotFound`。 |
| `OpenBlob(BlobId id, BlobOpenMode mode, BlobHandle& handle) const` | 输出槽须为空。`ReadOnly` 取得读视图。`Append` 另取得独占写权，也可读。并发争写返回 `Busy`。改名或移除其他名称后句柄仍绑定原 ID。 |
| `StatBlob(BlobId id, BlobStat& stat) const` | 返回当前可读起点、绝对 EOF、逻辑容量、冗余模式和名称数。开放尾可向 CS 探测，证据不足返回 `Unavailable`。 |
| `TruncateBlob(BlobId id, uint64_t new_length) const` | 按字节将尾部缩至绝对位置 `new_length`。目标须在当前可读起点与 EOF 之间，含两端，越界返回 `OutOfRange`。等于 EOF 成功，等于起点可清空保留数据。缩短活跃尾须先隔离写者，重新写打开后从新 EOF 追加。 |
| `FTruncateBlob(BlobId id, uint64_t before_offset, uint64_t& first_valid_offset) const` | 从头部按整 Chunk 释放。按原 Blob 绝对偏移定位，保留目标 Chunk 及其紧邻的前一个 Chunk，成功时返回实际可读起点。现有写者继续从原 EOF 追加。 |
| `HardLinkBlob(BlobId id, std::string_view new_name) const` | 给存活对象增加一个同级名称，所有名称共享内容、长度和写权。新调用遇到已占用的目标名返回 `AlreadyExists`，包括已绑定这个 ID 的目标名。 |
| `RenameBlob(BlobId id, std::string_view old_name, std::string_view new_name) const` | 在同一事务核对旧绑定并移动一个名称。原名已脱离该存活 ID 返回 `Conflict`。核对通过且两名相同返回 `OK`，其余已占用目标返回 `AlreadyExists`。 |
| `UnlinkBlob(BlobId id, std::string_view name) const` | 核对名称仍绑定该 ID，存活对象绑定不符返回 `Conflict`。解除后尚有名称即完成。最后一个名称解除时提交墓碑，有活跃写者时完成写侧隔离再报成功。 |
| `ListBlobNames(BlobId id, std::string_view after_name, uint32_t limit, BlobNamePage& page) const` | 按字节序列出该 ID 的名称。首页传空游标，续页取严格大于上一页末名的记录。`limit` 为 1–256。每页读当时的绑定，跨页并发改名可能漏看名称或以新名称再次看到它。列完返回空页，已删除 ID 返回 `NotFound`。 |
| `DeleteBlob(BlobId id) const` | 只有一个名称时删除该对象。多个名称返回 `Conflict`，调用方可列名后定向解除。新调用遇到已删除 ID 返回 `NotFound`。已提交的物理回收由后台完成。 |

| BlobHandle 方法 | 成功语义和边界 |
|---|---|
| `Append(std::string_view data, BlobAppendResult& out)` | 写者追加任意二进制数据，成功时返回完整调用的 Blob 起始 offset 和 length。默认三副本须全部确认。零长度追加排在此前写之后，返回当时的写游标。 |
| `AppendAsync(std::string_view data, BlobAppendResult& out, BlobCompletion& done)` | 与同步追加进入同一有序队列。`OK` 表示受理，最终结果由回调交付。 |
| `PRead(uint64_t offset, void* buffer, size_t length, size_t& bytes_read) const` | 两种打开模式均可按偏移并发读。起点低于本视图的 `first_valid_offset` 或高于已确认 EOF，返回 `OutOfRange` 和 0 个有效字节。起点恰在 EOF 返回 `OK` 和 0，从可读区间内跨 EOF 返回已校验的短读。 |
| `PReadAsync(uint64_t offset, void* buffer, size_t length, size_t& bytes_read, BlobCompletion& done) const` | 与同步读取使用同一校验、EOF 和短读规则。完成回调取得最终状态和有效字节数。 |
| `Sync(uint64_t& synced_end)` | 写句柄的同步屏障。取本句柄受理顺序中的一个切点，成功后 `[first_valid_offset,synced_end)` 已满足副本持久化条件，恢复能找回该区间。成功后仍可继续追加。 |
| `Close()` | 停止接受新 I/O 并排空已受理的调用。读句柄本地结束，写句柄向 MS 提交本轮边界并释放写权。成功后可按同一 ID 重新打开。空句柄和已成功关闭的句柄再次关闭返回 `OK`。 |

## 参数、身份和 ABI

| 类型 | v1 字段与约定 |
|---|---|
| `SdkOptions` | `std::string_view metaserver_endpoints` 为逗号分隔的端点，沿用现有控制面地址语法。`uint32_t request_timeout_ms` 默认 30,000，C/C++ 均以零选取该默认值。一次前台调用的排队、重连与内部重试共用一个预算。 |
| `BlobCreateOptions` | `std::string_view blob_name` 为集群内唯一的 1–255 个非 NUL 字节，区分大小写，斜线和尾随空格有意义。`uint64_t capacity_bytes` 为正的逻辑字节数。`ReplicaType replica_type` 默认 `Replica3`。`Replica1` 供显式单副本使用。`Ec6_3` 保留枚举值，在分布式 EC 写入和恢复就绪前，创建返回 `Unsupported`，名称仍可使用。 |
| `BlobId` | 16 字节值。高 64 位是持久化的集群命名空间，低 64 位是 MS 分配的对象序号，两者都必须非零。持久交换格式按高位字段在前、每字段大端序编码，允许序号有空洞。名称复用可以得到新的 ID。 |
| `BlobStat`、`BlobNamePage` | 前者含三个 64 位字节值。`capacity_bytes` 是逻辑容量，`used_size_bytes` 是绝对 EOF，`first_valid_offset` 是最早可读位置，初始为 0。保留字节数为 `used_size_bytes - first_valid_offset`。另有冗余模式 `replica_type` 和 32 位名称数 `link_count`。后者拥有 `std::vector<std::string> names` 和 `bool has_more`，供持有 ID 的调用方通过 `ListBlobNames` 取得实际名称。 |
| `BlobAppendResult`、`BlobCompletion` | `uint64_t offset`、`uint64_t length` 都以 Blob 用户字节计。`Done(Status final_status) noexcept` 交付一次异步完成。每个在途调用各自持有输出位置。 |
| `Status` | `code` 是调用方的分支依据，`cause_code` 保存底层原因，`message` 用于诊断。成功输出才可采用。 |

另提供两个本地值转换函数，均返回 `Status`。`FormatBlobId(BlobId id, std::string& text)` 输出恰好 32 个小写十六进制字符，高、低字段各 16 个，保留前导零。`ParseBlobId(std::string_view text, BlobId& id)` 只接受这种规范格式。例如高位 1、低位 42 编码为 `0000000000000001000000000000002a`。非法输入返回 `InvalidArgument` 并清空输出。解析只验证格式，访问时再校验集群归属。

C++ 门面通过窄 C ABI 转发。C 调用使用不透明客户端和句柄、定宽 ID、带长度的字节视图和函数指针加 context。C++ 容器和内部 Client、Photon、SPDK 类型均留在各自的库边界内。初始化、创建形参及 Stat 布局使用 Blob ABI 6。[当前 C 头文件](../../include/kytestore/c/blob.h)

| C ABI 对应入口 | 形参与所有权约定 |
|---|---|
| `kytestore_blob_client_init`、`kytestore_blob_create`、`kytestore_blob_stat` | Init 接收带地址字节视图和超时的 SDK 配置，复制地址。Create 接收 client、创建配置和输出 ID。Stat 的输出携带名称数和 64 位 `first_valid_offset`。 |
| `kytestore_blob_ftruncate(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint64_t before_offset, uint64_t* first_valid_offset)` | 同步返回 `kytestore_blob_status_t`。结果指针必填，空指针返回 `InvalidArgument`。失败时将有效输出槽清零。 |
| `kytestore_blob_hard_link`、`kytestore_blob_unlink`、`kytestore_blob_list_names` | Link/Unlink 接收 client、ID 和名称。List 接收 client、ID、游标、limit 和由调用者提供的 limit 个名称槽，输出条数及 has_more。每槽携带长度、最多 255 字节的名称和末尾 NUL。 |
| `kytestore_blob_append`、`kytestore_blob_pread`、`kytestore_blob_sync` | Append/PRead 的可选 completion 同时支持同步和异步。Sync 接收 handle 和 64 位末尾输出指针。 |
| `kytestore_blob_id_format`、`kytestore_blob_id_parse` | 前者写调用方提供的 33 字节缓冲区（含末尾 NUL），后者取带长度的文本并输出 ID。均可在初始化前调用。 |

其余对象操作沿用 `kytestore_blob_` 前缀的 `lookup_id`、`open`、`rename`、`truncate`、`delete` 和 `close`。C 的 client/handle release 只管理资源。C 和 C++ 对同一操作交付相同的主状态和原因码。

## 头部释放的偏移规则

`FTruncateBlob` 按当前映射中各 Chunk 实际覆盖的半开区间定位。恰在两个 Chunk 的交界处选后一个，恰在 EOF 选最后一个有数据的 Chunk。只计算已生效且非空的映射，跳过空段和未采用的候选。保留目标及其前一个有效 Chunk 后，更早的完整 Chunk 才能回收。BlobId、保留数据的原偏移、EOF 和容量均保持原值，所有硬链接共享新的可读起点。可追加额度仍为 `capacity_bytes - used_size_bytes`。

例如四个连续 Chunk 各占 64 MiB，EOF 为 256 MiB。传入 150 MiB 命中第三个 Chunk，保留第二、第三、第四个，只释放第一个。调用返回 64 MiB，新视图可读 `[64,256) MiB`，下一笔 Append 从 256 MiB 开始。

| 输入或状态 | SDK 结果 |
|---|---|
| `before_offset <= first_valid_offset`，或没有更早的完整 Chunk 可释放 | `OK`，返回当前实际起点，即使它已超过本次请求值。新建空 Blob 的起点为 0，截尾到非零起点后仍返回该起点。 |
| 请求超过已核实的 EOF | `OutOfRange`。开放尾的证据不足以裁定时返回 `Unavailable`。 |
| 元数据决定已提交 | `OK`，返回本次决定的起点。物理回收可延后。SDK 重试同一操作时返回原决定。 |
| 在时限内无法确认决定是否已提交 | `OutcomeUnknown`。随后 `StatBlob` 可查询当前实际起点，期间其他操作也可能已推进它。 |

两种语言的接口在失败时都将有效的起点输出槽清零。只有 `OK` 返回的数值才代表本次决定。

## 写入、同步与恢复

- **Append 成功**表示整个调用已达到配置的副本写入确认条件。普通 CS 回执的边界是 direct I/O 完成，设备仍可能持有易失缓存。三副本、同段、连接已预热时，普通 Append 只需一轮并行 CS RPC，已缓存范围的 PRead 直接读一份合格副本。两条前台路径均为零次 MS/RS RPC。[当前单盘写入和 Seal](../publish/sdk.md#chunk-operations)
- **Sync 成功**表示当时映射中从可读起点到返回位置的内容可在设备遵守 flush 契约、配置副本仍可恢复的故障模型内经受掉电重启。它覆盖屏障前受理且形成连续确认前缀的写，包括跨段写。后续新受理的写另行排序。存在尚不能裁决的前序写时返回 `OutcomeUnknown`。失败输出为 0，先前成功屏障的保证仍有效。显式 Truncate、FTruncate 和 Delete 可以随后改变对象的可读范围。
- **Sync 的实现门槛**包括核实所有涉及段的持久化回执，并在 MS 按 BlobId、写代次和映射版本提交可恢复下界。三副本模式要求三个指定 slot，单副本模式要求该盘。已物理 Seal 的段可复用证据。开放尾最后一个物理页可能在后续追加时被重写，已同步的部分页必须在后续写断电时仍可恢复。首个实现可在屏障处完成该段的持久 Seal，下一次追加换段，重复同步同一前缀可复用原决定。此做法的短段和元数据成本应在高频 Sync 单独测量。现有 CS 的 Seal 可刷设备，MS 排入 Seal 待办或普通 Checkin 只表明元数据进度。[CS Seal 路径](../../src/chunkserver/spdk_chunk.cc) · [MS 一致性设计](metaserver-api-and-mysql.md#关键事务)
- **Close 成功**表示句柄结束，已受理的 I/O 和回调已排空，写者的逻辑边界已由 MS 采用。需要显式掉电持久点的应用先调用 Sync，同步完仍可保持同一 writer。Close 结果未明时句柄停止接收新 I/O，仍存活的句柄可再次 Close 来收敛原关闭意图。析构负责资源释放，需要知道关闭结果的调用方应显式 Close。

例如，写者从 8,192 字节处追加 1,024 字节并收到 `OK(8192,1024)`。在没有其他写入时，随后 Sync 成功返回 9,216。若这次 Sync 超时，应用仍掌握上述追加的成功结果，可以在有效写句柄上重试屏障。重新追加这 1,024 字节会产生另一笔写入。

## 并发、错误和重试

- 同一个 Blob 一次只有一个写者，同句柄的同步和异步追加按 SDK 受理顺序分配连续 offset。并发线程可按成功返回的实际区间确定位置。PRead 各自携带 offset，可并发进行。打开尾段的读者可能先看到尚未被写者确认的字节。截断或删除后，旧读视图自然失效，期间仍可能读到已移除的字节。新打开或刷新的视图采用新的可读起点、EOF 或墓碑。
- 异步提交失败时零次回调，成功受理后在进程存活时恰好一次 `Done`，允许在提交返回前内联完成。写输入保持只读，读缓冲区、输出和 completion 保持有效至完成。SDK 在进入回调前写好结果并结束对用户缓冲区的 I/O。SDK、句柄及回调对象的生命周期覆盖回调返回。普通线程可以调用，网络推进使用共享运行时。用户耗时工作交给应用自己的执行器。同句柄完成回调中同步调用 Sync 或 Close 返回 `Busy`，避免等待自己。移动或销毁句柄前，调用方应结束并发使用。
- 单次 Append 或 PRead 大于 16 MiB 进行稀疏提示，大于 64 MiB 整笔返回 `RequestTooLarge`。Append 超出 Blob 容量返回 `OutOfRange`，在发出数据前验证。读偏移加长度溢出返回 `OffsetOverflow`。PRead 在长度为零时允许空缓冲区，仍检查起点是否在当前可读起点与 EOF 之间，含两端。只读句柄调用 Append 或 Sync 返回 `InvalidArgument`，已关闭句柄上的 I/O 返回 `Closed`。队列满可返回 `Busy`。读取校验失败并耗尽可用副本时保留 `CrcFailed` 等具体原因。
- Create/Lookup/Parse 失败将 ID 清零，Open 失败时原本为空的输出句柄保持为空，Stat 和名称页失败清空输出。对象操作收到外集群的 ID 返回 `InvalidArgument`，本集群中已删除的 ID 在新视图返回 `NotFound`。Append 最终失败或提交拒绝时返回 `{UINT64_MAX, 0}`。PRead 失败返回零个有效字节，直接写入的缓冲区可能已有部分内容，调用方应丢弃。本次修改可能部分生效而结果未明时，状态为 `OutcomeUnknown`，底层超时等原因放入 `cause_code`。应用重发 Append 可能重复数据，观察 EOF 也不能证明某一笔写成功。
- Create 和其他控制面变更使用 SDK 内部的 `operation_id` 重试。同一次创建即使丢失回包、名称随后改绑，也能凭原决定取回原 ID。应用重启后新发起的 Create 只表达新的独占创建。此时 Lookup 只能找当前对象。明确未生效的超时可返回 `DeadlineExceeded`，可能已经提交而时限内仍无法确认则返回 `OutcomeUnknown`。应用通过同步返回或回调消费结果。[MS 操作结果](metaserver-api-and-mysql.md#操作结果与重试)

## 参考设计取舍

| 参考设计中的能力 | KyteStore v1 的取舍 |
|---|---|
| 按路径打开，Stat 可取出 MS 分配的结构化 ID | 创建和按名查询直接返回 ID，打开显式接受 ID。调用方可持久化它，重开和改名后仍寻址同一对象。 |
| 名称硬链接、属性、批量操作、Pool 遍历 | 保留单名称管理与按 ID 列名。它们支持名称复用和有条件删除。全局遍历、批量、TTL、xattr、依赖和归档可按独立场景扩展。 |
| Read/Write 游标、历史 PWrite、多类缓冲区和回调 | 数据面只暴露二进制 Append 和指定位置的 PRead。内部可聚合请求、拆段、使用散布聚集 I/O。用户 buffer 的有效期和完成方式统一。 |
| Sync、范围同步和可选元数据同步 | 只提供同步的前缀屏障，调用者能明确选择每一批数据的掉电持久点。普通写和读取继续走原来的短路径。 |
| 控制面按绝对偏移释放整 Chunk 前缀，额外保留一个前置 Chunk | 将能力公开为同步的 `Sdk::FTruncateBlob`，直接返回实际起点。没有可释放段也可成功，适合应用按保留策略定期调用。 |
| 公开 C 函数、内部 C++ 层次和元数据 RPC 各有职责 | 对象、名称与句柄形成面向应用的 API。放置、写者隔离、Chunk 修复、内部 Trim 及按操作号查询由 SDK 和服务端协作完成。 |

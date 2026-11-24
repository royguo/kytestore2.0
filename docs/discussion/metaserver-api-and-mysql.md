# MetaServer v1 接口、MySQL 模型与恢复事务

本方案对应已确定的 Blob SDK v1（C ABI 6）。MetaServer（MS）持久化名称、独占写权、分段映射、封存和回收决定。首版采用多个无状态 MS 连接同一 MySQL 可写主库，复用公共 metastore。RootServer（RS）负责节点与磁盘的地址和租约，ChunkServer（CS）执行数据 I/O。以下 Blob RPC 和恢复事务是待实现的设计。[SDK 公开接口](../publish/sdk.md#blob-interface) · [SDK 读写时序](blob-sdk-and-metaserver.md) · [现有 MS](../../src/metaserver/metaserver.cc) · [公共 metastore](../publish/metastore.md)

## 参考设计与首版取舍

| 参考系统已采用的机制 | KyteStore 的具体选择 |
|---|---|
| 名称表指向稳定的对象序号，多个名称共享 Blob 和写归属 | 建名和对象在一笔事务内生效。用反向索引支持 SDK 按 ID 分页列名，删除最后一个名称才产生墓碑和回收意图。 |
| 读打开交付映射，写打开取得租约。AddChunk 固定前段的实际长度并登记后继。普通 Close 后能按同一 ID 重开 | 分开 OpenRead 和 OpenWrite。写者持有同代尾段时直接写 CS，读者按实际起点查段。短段、空段及头部释放都可保留原偏移。 |
| Checkin 记录进度，数据面另行确认写入和同步。参考实现对 Checkin 的归属检查弱于 AddChunk | 各项进度更新都验证写代次和段身份。Checkin 是恢复下界，SyncWriter 单独确认持久边界。 |
| 每 Pool 复制元数据，短期请求缓存识别重复操作，后台盘点推动实际副本追上已决拓扑 | MySQL 主库提交提供权威决定，业务结果和待办与变更一起持久化。任一 MS 都能接续重试，后台按实例、版本安装或回收副本。 |
| FTruncate 按绝对偏移定位并保留前一段，靠前而无段可释放可返回 ALREADY_TRUNCATED | MS 和 SDK 对无变化的调用返回 OK 及实际起点。保留原逻辑偏移与 EOF，前台只提交逻辑可见范围和回收意图。 |

Replica3 要求三个不同节点全部确认，Replica1 需显式选择。首版 EC 创建继续返回 `Unsupported`。EC 的候选段准备、条带补齐和候选提交有独立的证据要求，待分布式 EC 写协议确定后再增设接口。

## SDK 调用会经过哪些服务

| SDK 场景 | 正常路径 | MS 的作用 |
|---|---|---|
| Initialize、BlobId 格式化与解析、关闭读句柄 | 本地 | 会话在需要时创建。 |
| 打开、查名、管理名称、Stat、Truncate、FTruncate、Delete | SDK → MS | Stat 或截断涉及开放尾且进度证据不足时，再查同代 CS。 |
| 普通 Append / AppendAsync | SDK → 全部指定 CS，并行一轮 | 预热后同段一次请求为零次前台 MS/RS RPC。写游标由 SDK 管理，Checkin 可异步合并。 |
| 普通 PRead / PReadAsync | SDK → 一份可用 CS | 命中当前读视图为零次 MS/RS RPC。开放尾增长先问原 CS，原段不足或映射失效时才 GetChunks。 |
| 换段、Sync、关闭写句柄 | SDK → MS 并按需联系 CS | 依次对应 AddChunk、SyncWriter、CloseWriter。写 Close 结束本轮写权，Sync 提供独立的持久边界。 |

## SDK 到 MS 的接口

下表是内部 MS Client 的方法。请求携带方法、集群作用域、剩余时限与可选 trace 标识。需要重放原决定的控制变更携带 SDK 内部生成的 `operation_id`。续租按 renew_sn 重放，合并进度按已验证的同代连续回执推进，无需为每次心跳或 Checkin 插入操作记录。回执提供 `Status(code,cause_code)`，以及该方法的结果或处理中阶段。CreateSession 返回集群命名空间，SDK 将重连和写重试绑定到同一集群。现有写者的操作同时校验 session、writer_epoch、当前 ChunkId/index 与放置版本。进度相等也要校验归属。

| 方法 | 输入 → 成功产物 | 触发时机与事务边界 |
|---|---|---|
| `CreateSession / RenewSession / CloseSession` | Create 传 client instance 和操作号，返回 namespace_id、session_id 和剩余租期。Renew 传 session_id 和 renew_sn，返回接受的序号和剩余租期。Close 指定 session_id 和操作号 | 一个 SDK 的多个写句柄共享会话，按数据库时间续租。重放 Renew 返回剩余租期。过期会话不能复活，CloseSession 阻止新写权并为未关闭写者登记接管。 |
| `CreateBlob` | 集群命名空间、SDK 内部 operation_id、正容量、冗余策略、必填 blob_name → BlobId | 一个事务创建对象、占用名称并保存本次操作的结果。原调用重试取回已分配 ID。新的公开调用争用同名返回 `AlreadyExists`。 |
| `LookupBlobId` | blob_name → BlobId | 从权威主库按完整名称点查。未绑定时返回 `NotFound`。后续 Open 和数据访问绑定所得 ID。 |
| `HardLinkBlob` | BlobId、new_name、operation_id → 最终状态 | 锁定存活对象，插入名称，名称数加一。任何已占用的目标名对新操作均返回 `AlreadyExists`。 |
| `RenameBlob` | BlobId、old_name、new_name、operation_id → 最终状态 | 锁定存活对象，核对原绑定后移动一条记录。原名不符返回 `Conflict`。核对通过且名称相同即成功。其他已占用的目标名返回 `AlreadyExists`。名称数保持原值。 |
| `UnlinkBlob` | BlobId、name、operation_id → 最终状态或删除进度 | 锁定存活对象，核对绑定，原名不符返回 `Conflict`。解除后还有名称即完成，否则进入最后引用删除流程。前述三个名称写操作遇到已删除 ID 均返回 `NotFound`，同一操作重试先取原决定。 |
| `ListBlobNames` | BlobId、after_name、limit → 名称页和 has_more | 对象存活性和按 `(blob_seq,blob_name)` 顺序的索引范围在同一条语句的视图内读取。游标为独占下界，多取一条判断续页。已列尽返回空页，已删除 ID 返回 `NotFound`。 |
| `OpenRead` | BlobId → 容量、策略、map_version、first_valid_offset、封存前缀、活跃尾描述、首批映射及对应的 Trim 清单 | 读打开从权威主库取同一版本的视图。墓碑返回 `NotFound`。读者缓存这份映射，后续按范围使用 `GetChunks`。 |
| `StatBlob` | BlobId → 名称数、容量、策略、first_valid_offset、已采用段的绝对末尾、可选活跃尾描述及进度下界 | 名称数和可读起点取自对象行。已关闭写者的 Blob 可以只查 MS。存在开放尾时，SDK 用同一代尾段的 CS 观测计算本次可读 EOF，证据不足返回 `Unavailable`。 |
| `OpenWrite` | BlobId、session、operation_id → writer_epoch、尾段计划、写起点及读视图的 first_valid_offset 和 map_version | 同一事务取得唯一写权并登记新 ChunkId、index 与目标 slot。空段可以有计划而无数据。原操作重试返回同一计划，竞争写者收到 `Busy`。旧尾段未收敛时返回恢复进度或重试提示。 |
| `GetChunks` | BlobId、offset、length、分页游标、可选最小 map_version → map_version、first_valid_offset、段起点和长度、开放尾和拓扑、Trim 清单 | 只交付仍在当前视图的映射。请求低于可读起点时携带当前版本和起点返回 `OutOfRange`。已采用短段按实际边界查找。开放尾增长由读者向 CS 发现。 |
| `CheckinChunk` | 当前写者、计划、已连续确认的尾部长度及对应回执 → 进度下界 | 写者按时间/字节阈值合并或附在其他控制请求上，只处理有变化的尾段。核对身份、实际边界和副本，各种重试均不能使下界倒退。失败可合并到下轮，不延迟已满足数据策略的 Append。 |
| `SyncWriter` | BlobId、operation_id、session/epoch、map_version、SDK 屏障位置及连续写回执 → synced_end、map_version，或处理中阶段 | MS 先固定目标边界，取得覆盖保留范围的所需副本持久化证据后才完成。写者保留写权，重放取回同一屏障结果。 |
| `AddChunk` | BlobId、operation_id、session/epoch、上次采用边界、可选旧尾计划及连续回执 → 旧段采用长度、唯一后继计划和 map_version | 常规换段原子采用旧尾并登记 Seal、分配新段。Sync 后若已无开放尾，只从已采用末尾分配。事务外准备放置，SDK 按计划并行建新 CS 实例。 |
| `CloseWriter` | operation_id、owner/epoch、最后计划与边界回执 → 最终采用长度、关闭结果 | 写者先排空已发请求。一次事务采用旧边界、入队 Seal 并释放本轮写权。尾批未明改走 `Recovering`。其他 Blob 和同一 Session 继续工作。 |
| `TruncateBlob` | BlobId、new_length、operation_id → 已采用的 EOF 和 map_version，或待确认的尾段上下文 | 先拒绝低于当前可读起点的目标。对已关闭的对象核实当前长度并提交。缩短活跃尾时保存截断意图，由内部第二阶段携带旧 session、writer_epoch、尾段计划及隔离证据确认。SDK 对一次公开调用交付一个最终状态。 |
| `FTruncateBlob` | BlobId、before_offset、operation_id → 本次决定的 first_valid_offset 和 map_version | 依据实际段边界和已确认的开放尾进度确定保留起点。提交后即可应答，后台分批回收。没有可释放段时记录并返回当前起点。 |
| `DeleteBlob` | BlobId、operation_id → 墓碑进度 | 锁住对象时须恰有一个名称，否则存活对象返回 `Conflict`。通过反向索引取出唯一名称，与解除最后一个名称共用同一删除流程。 |
| `QueryOperation` | 集群或 Blob 作用域、operation_id、方法 → 原决定及结果、仍在处理或尚无记录 | 仅供内部 Client 查控制请求。仍在处理可带 retry_after，尚无记录时只能安全重放同一意图。同键不同方法或参数返回 `Conflict`。SDK 将超过预算且可能已生效的调用交付为 `OutcomeUnknown`。 |

OpenRead、可读的 OpenWrite 和 GetChunks 复用同一种读视图，含 `first_valid_offset`、`sealed_prefix_end`、`map_version`、按实际地址排序的段、开放尾标识及相关 Trim 版本和完整清单。GetChunks 的游标绑定对象、视图版本及下次位置，同时限制段数和响应字节。名称分页沿用 SDK 独立的弱一致性契约。空集群可建立会话并创建具名空 Blob。读者可立即按名解析并只读打开它，首次写打开时再登记 Chunk 计划。

名称允许制表符、换行和非 UTF-8 字节。建议 MS Blob RPC 采用长度前缀的二进制帧和集中维护的消息定义，名称、游标和 ID 均使用字节串。控制响应先校验长度再分配，按整段描述分页，确保每个已返回段的 Trim 清单完整。单段最多 1,024 个 Trim 范围，合并后仍超过该上限时在变更事务内返回 `MetadataLimitExceeded`，保留原决定。现有小型控制帧可继续承载心跳。两类协议共享状态码，传输帧结构留给协议评审。[现有控制面报文](../../include/kyte/protocol/root_rpc.h) · [单盘修复清单上限](../../include/kyte/repair_client.h)

段计划包含全局不复用的 ChunkId、递增段序号、Blob 逻辑起点、容量、冗余类型、writer epoch、placement revision 和每个目标的 node_id/disk_id/slot。地址由 RS 解析，CS 本地随机 UID 在创建后绑定到所属盘。各副本的 UID 可不同。对于 Create 超时/AlreadyExists，按原计划查描述并验证创建代次、容量、角色和实例。不同 generation 的报告不得覆盖现用绑定。MS 在控制路径或盘清单中补齐 UID，无需为了取得普通写的授权而等待每一份 UID 向 MS 重新登记。[建段与对账](chunk-creation-and-reconciliation.md)

## CS 接口和后台工作

| 方向与接口 | 职责与结果采用条件 |
|---|---|
| SDK → CS · Create/GetDescriptor、Append、PRead、GetChunkInfo | SDK 持已绑定计划建段、带实例 UID 和 expect_offset 追加，按 ChunkId 读，按需探测开放尾段。追加在已有单写串行点检查本地绑定的 writer_epoch 和屏障，返回可归属到请求、目标和确切区间的回执。已有 CS 的 UID、offset、CRC 和空间准入继续生效。 |
| MS/恢复 worker → CS · `FenceTail`、Seal、Trim、Delete | FenceTail 收敛在途写并持久化旧写者屏障，返回可复核的稳定前缀。它不截短健康数据。Seal 以 MS 已决断的采用长度、版本和各盘 UID 执行。Trim/Delete 同样绑定目标实例。超时后重复原操作，不从未知状态推断完成。 |
| MS → RS · `ListDisks / Resolve` | 通过 RS Client 选故障域不同、观测新鲜且可接收写入的盘。RS 解析 node/disk 到 endpoint。MS 持久化逻辑身份和放置，端点可刷新。 |
| CS → MS · 心跳、`ReportReplicaState` | 心跳确认接收当前盘和 RS 会话的存活观测。增量报告携带 disk、会话、报告序号及实例的 UID、健康、损坏范围、长度。MS 核对代次并返回已接受序号。同一报告重试可复用回执，过期观测不能更改写权或采用长度。 |
| MS → CS · `ListReplicaInventory` | 按盘、扫描代次、ChunkId 游标和页上限取一页描述，结束页才完成一轮。盘点缺项时先按实例点查，核对权威计划后再决定修复或回收。 |
| CS 修复 Client → MS · `GetRepairTopology` | 输入目标 Chunk、slot 及已知决定版本，取得已封存目标、合格来源、seal_length、seal_revision、placement_revision 及完整 trim_revision/清单。Blob 截尾在已封段内时，仍按原 Chunk 物理封存长度验证恢复。 |
| 内部保留策略 → MS · `RecordChunkTrim` | 输入 ChunkId、封存版本、向内对齐的有效页范围和操作号。一次事务合并权威范围、推进 trim_revision 和 Blob 读视图版本，并登记物理待办。返回已采用的范围与版本。Blob 的两种截断各自操作映射。 |
| 维护执行方 → MS · `ClaimWork / ReportWork` | 领取有上限的一批任务及领取代次。报告绑定 task_id、领取代次、决定版本、目标 UID、观测和结果。MS 条件确认后再采用新副本或结束回收。工作状态可在 MS 内按任务查询。后台任务跨重启重试，每次外部 RPC 有时限和退避，修复总带宽沿用 maintainer 的限额。 |

这些是协议职责。现有单机 Client 已能查描述、Append、读取、操作封存副本。应新增健康尾段的写屏障及创建代次持久化，并为回执补齐分布式身份。用一次普通 GetInfo 读出的长度直接发可截断的 Seal，中间仍可能接收迟到写。[内部 Client](../../include/kyte/internal_chunk_client.h) · [单盘描述](../../include/kytestore/client/types.h) · [修复 Client](../../include/kyte/repair_client.h)

## MySQL 表与访问路径

首版多实例 MS 连接同一 InnoDB 可写主库。BlobId 包含集群命名空间和在该命名空间内不复用的 64 位序号。ChunkId 同样在集群中唯一。后端靠服务自己的 schema 迁移与业务事务封装接入公共 metastore。下表列出建议的索引，每个索引都服务一条实际访问路径。[metastore 契约](../publish/metastore.md)

| 表 | 主键 / 二级索引 | 持久事实和访问者 |
|---|---|---|
| `ms_namespace` | PK(namespace_id)，首版每个权威库一个命名空间 | 集群身份、Blob 和 Chunk 各自已保留的最大发号水位。各 MS 用短事务领取互斥号段，允许空洞。 |
| `ms_blobs` | PK(blob_seq)，INDEX(owner_session,blob_seq) | `link_count`、容量/策略、状态、first_valid_offset、sealed_prefix_end、synced_end、活跃尾指针、next_chunk_index、owner_session、writer_epoch、map_version、recovery_id。截断或回收后 next_chunk_index 继续递增。可读起点是初值为零的 64 位无符号字节偏移。名称数只计普通名称。不同 Blob 的写权独立。 |
| `ms_blob_names` | PK(blob_name)，INDEX(blob_seq,blob_name) | 每条记录含一个 `VARBINARY(255)` 名称和它直接指向的对象序号。主键支持按名取 ID，反向索引支持名称分页，以及按 ID 删除时找出唯一剩余名称。 |
| `ms_sessions` | PK(session_id)，INDEX(lease_until,session_id) | 所有者、最近续租序号、DB 到期时间。按主键续租，按过期时间小批回收。批量续租仅确认原有效会话，过期会话不能自行复活。 |
| `ms_chunks` | PK(chunk_id)，UNIQUE(blob_seq,chunk_index)，UNIQUE(blob_seq,sealed_start) | 所属 Blob、plan_start、创建 epoch、容量/角色、placement_revision、状态、checkin_length、mapped_length、seal_length/revision/time、trim_revision。已采用段用 mapped_length 限制 Blob 可见范围。切入已封段时保留其物理 seal_length。正长度已采用段填写 sealed_start。头部释放的旧行可保留该键至后台回收。开放段、空段及截尾移除的段为 NULL。序号不复用。 |
| `ms_chunk_replicas` | PK(chunk_id,slot)，UNIQUE(disk_id,chunk_id) | 已决定的 node/disk/角色和绑定 UID。观测到的 UID/状态、长度及代次单独保存。主键按段取全组，反向索引按盘作有界清单对账。 |
| `ms_trim_ranges` | PK(chunk_id,first_page) | 每段已决定、合并后的半开页范围 end_page。一次有限查询取全，写者锁定所属段行合并重叠范围。 |
| `ms_operations` | PK(scope_id,operation_id)，INDEX(expires_at,scope_id,operation_id) | 保存创建、名称变更、换段、显式 Sync、关闭、尾部截断、头部释放、删除等控制操作的方法、参数摘要、阶段、原决定或结果和到期时间，用于幂等重试。 |
| `ms_work` | PK(task_id)，UNIQUE(kind,subject,slot,decision_revision)，INDEX(available_at,task_id) | 事务内登记应执行的决定。分别记录领取代次、可重领时间和分页进度，支持多个 worker 并行。 |

随机定位用 `blob_seq = ? AND sealed_start >= ? AND sealed_start <= ? ORDER BY sealed_start DESC LIMIT 1`，下界取本视图的 first_valid_offset，上界取请求偏移，再验证落点所属的实际半开区间。头部释放可用同一索引取得目标及紧邻前段，开放段由 Blob 行的尾指针点查。封存区间内若出现映射空洞，返回元数据错误。短段、空段以及 Close 后从相同偏移重开都要覆盖。按盘枚举使用 `disk_id = ? AND chunk_id > ? ORDER BY chunk_id LIMIT ?`。读视图限制每页段数和编码字节数，游标绑定 Blob、版本和位置，跨页遇到版本变化时重新定位。单个 Chunk 的 Trim 清单必须完整交付。

### 名称索引和对象身份

SDK v1 要求创建时具有一个名称，存活时有一个或多个名称。首版每个集群一个命名空间。MS 按主键执行 `SELECT blob_seq FROM ms_blob_names WHERE blob_name = ?`，加上命名空间即得完整 ID。绑定和对象存活性同一事务发布，一次名称解析只需一次点查。名称占 1 至 255 个非 NUL 字节，大小写、斜线和尾随空格均按字节精确匹配。SDK、MS 和名称列约束执行同一规则。在 65,536 个名称的 MySQL 探针中，主键点查返回一条，反向索引为 16 个名称的一页返回了含预读项的 17 条。[二进制字符串比较](https://dev.mysql.com/doc/refman/8.4/en/binary-varbinary.html) · [名称与段定位的实测记录](../benchmarks/2026-11-24/metaserver-index-probe.md#frozen-sdk-name-and-front-truncation-queries)

**BlobId 发号。** SDK 继续用两个 64 位字段传递不透明身份。高 64 位取集群初始化时持久化的非零 `namespace_id`，独立发号的集群须使用不同命名空间。低 64 位取该命名空间从 1 开始分配的 `blob_seq`。名称、IP 和物理放置各自独立于这两个字段。SDK 可保存、传递和比较完整 ID。任一字段为零属于 `InvalidArgument`。MS 先核对命名空间，外集群的 ID 返回 `InvalidArgument`，本集群内查无存活对象返回 `NotFound`。

MS 在主库事务内锁住水位行，将 `reserved_through` 从 H 提高到 H+N，提交成功后才使用区间 `[H+1, H+N]`。提交结果未知时放弃该批，重启也放弃本地剩余号段。分配前检查整数上界，耗尽时拒绝创建。多个 MS 的号段互斥，创建提交顺序可能交错。ID 对重命名、换写者和截断稳定，删除后永不复用。切主或灾备恢复后，同一命名空间恢复写入的前提是保有已确认的发号水位和元数据提交。[InnoDB 事务内锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)

**创建与重试。** 在 BlobId 分配前用带类型的集群命名空间作为创建操作的作用域。SDK 为一次调用生成内部 operation_id，并在自动重试中沿用。MS 在同一事务写入对象、首个名称和 `ms_operations` 的结果，创建参数摘要覆盖初始名称、容量和冗余模式。同一调用重放时，先按操作号核实方法和参数并取回原决定，即使初始名称已被其他对象使用。应用在重启后发起 Create 属于新的独占创建，此时查询名称只能取得当前绑定。名称变更也复用这份操作记录，同名重新挂回同一 ID 后，已提交的旧 Unlink 重试只返回原决定。[公开创建契约](blob-sdk-api.md#并发错误和重试)

**并发和回收。** 名称写事务先按序号锁住对象行，再按字节序处理涉及的名称键，目标竞争由名称主键裁定。创建或增加名称、移除名称分别与 `link_count` 更新一起提交，计数使用无符号 32 位并在加一前检查上界，超限返回 `MetadataLimitExceeded`。改名只移动绑定。对存活对象始终有 `link_count = 名称行数 ≥ 1`。若建链接先提交，并发解除原名只移除该名。若最后解除先提交，事务删除名称、将计数置零、标墓碑并登记回收意图，后到的建链接返回 `NotFound`。工作项和写屏障按原对象和副本身份执行，旧名可在提交后立即复用。普通名称变更与写租约、Chunk 映射版本各自独立。

## 关键事务

| 操作 | 同一事务内 | 事务外与故障处理 |
|---|---|---|
| 写打开或换段 | 验证归属、lease、代次及旧段。保存计划和不可复用的新 ChunkId。换段另采用旧边界、登记 Seal 和更新 map_version。 | 从新鲜 RS 观测选盘，在事务外准备候选。同一操作重试得到同一计划。SDK 向计划内 CS 建段。放置失败只能废弃该计划并分配新 ID。 |
| Checkin、正常 Close | 核对所有匹配 slot 的边界回执、当前计划与容量。Checkin 推进下界。Close 的最终边界必须覆盖下界，并在同一事务清除写归属、预约 Seal。 | 建立在单 writer、有序 CS 写和可信集群 SDK 的前提上。候选边界回执绑定同代和准确的最后区间，不能只采信 SDK 报一个长度。零长度段单独回收。 |
| SyncWriter | 第一次事务登记操作目标。若屏障切入开放尾，则按 SDK 排空后核对过的连续回执固定该段长度，解除开放尾指针并登记 Seal。最后一次事务按当前写代次、映射和已保留区间的副本持久化证据，提交 synced_end 和原结果。 | SDK 将屏障后的写排在其后。基于已提交的 Seal 决定，在事务外取得各指定 slot 的设备 flush/Seal 回执并持久登记进度。可复用同代不可变段的证据。写者保持写权，下一次非空追加按需 AddChunk。空屏障、重复同步和容量已满时均可在无需分配新段的情况下完成。截尾或墓碑使旧证据失效。 |
| 异常接管 | 阶段一按旧 epoch 固定 Recovering 和 recovery_id。阶段二比较同一代次、证据与已知下界，采用旧段、推进 map_version、入队 Seal，释放旧写权。 | 两个事务之间才执行 `FenceTail` 和副本核实。Replica3 至少需要两个不同原始 slot 的同代冻结证据，且长度与候选后缀相符。Replica1 需要原盘冻结并核实。证据不足时继续收集或等待原盘恢复，保持此前可安全读取的前缀。持续缺乏证据时暴露待人工裁决状态。既有自动数据修复只处理封存段。 |
| 读与分页 | 从权威主库读 Blob 版本、位置、Trim 与状态，末尾复查版本。所有改变读视图的决定在本 Blob 的同一事务递增 map_version。 | MS 连接池显式设置 READ COMMITTED。该级别下每条一致性读取得新快照，首尾版本不一致即按新版本重试。版本用于组装一致的映射和识别迟到响应，旧读句柄自行按需刷新。CS 尾部增长无需改变 map_version。 |
| Truncate | 校验 `first_valid_offset <= new_length <= EOF`，越界返回 `OutOfRange`。缩短时，发布新 EOF、切点段的映射长度和新 map_version，将 synced_end 裁剪为 min(synced_end,new_length)，解除旧写权并登记后缀回收意图。 | 开放尾在事务外隔离并核实。最终提交复查可读起点、操作 ID、旧写代次和尾段版本。恢复或重试取回原决定，即使期间又有追加也不能再次截断，旧 Sync 也不能抬高新映射的水位。按旧段 ID/实例回收，重新开放写入前释放已退出映射的起点索引。 |
| FTruncate | 锁定 Blob 行，核对映射版本，按实际有效段确定保留起点。起点前移时递增 map_version 并登记区间 `[旧起点,新起点)` 的回收工作。同一事务保存操作结果，重复或无可释放段时也可重放原决定。 | 落点依赖开放尾且现有证据不足时，在事务外核实，提交前复查尾段身份和版本。回收按区间分页，以原 ChunkId、各盘 UID 和决定版本执行。活跃写者沿用原写权和尾段，读映射及修复决定从提交起即排除已释放段。 |
| Chunk 内部 Trim | 已封 Chunk 的有效丢弃页仍按 ChunkId 和版本合并到权威清单，再登记物理待办。 | 坏页和丢弃范围重叠时，修复按权威清单处理。Blob 截尾只需变更映射和 EOF。 |
| 最后一个名称的 Unlink 或单名称 Delete | 一次提交墓碑、释放最后的名称和回收意图，拒绝新写权。活跃写者存在时记录仍须隔离的旧计划，屏障确认后用条件事务完成操作。 | 在全副本确认策略下，原计划至少一个必需 slot 已持久隔离，即可阻止旧写者的新追加获得完整回执。Replica1 必须隔离其唯一 slot。已在途的回包有可能晚到。大 Blob 的物理回收按段/盘分批推进，不持 Blob 锁等待 CS。 |

显式尾部截断允许新 EOF 小于旧写代次的 Checkin 下界。提交后拒绝该代次迟到的 Checkin、AddChunk 或 Close，防止旧尾重新进入映射。若截断回包丢失，SDK 用原 operation_id 取回决定。应用在后来已有追加时重新发起同长度的调用，表达的是一次新的截断。

在主库取租约时刻，SDK 以单调时钟保守地从请求发出时计剩余租期。过期先停止新投递。DB 隔离通过主库事务、会话与 Blob 行完成，按 session、Blob、按字节排序的名称、升序 Chunk、slot、operation、work 的统一顺序加锁。按需锁定待修改的行，续租不会因普通 Append 争用这些行。MS 崩溃后另一实例可恢复同一操作。故障切主须保证已确认的 MS 事务不会回退。所有外部 CS/RS RPC 均在事务外。工作领取先提交，再做 I/O，报告按领取代次 CAS。[已有事务与错误处理](../publish/metastore.md) · [InnoDB 事务隔离](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)

## 操作结果与重试

| 状态 | SDK 可依赖的事实 |
|---|---|
| `AlreadyExists`、`NotFound` | 当前名称已占用，或本集群中已没有该名称/对象。带原操作号的重放先查原决定。 |
| `Busy`、`Conflict` | 写权被占用或正接管时可退避。旧 epoch、绑定不符、同一操作号换参数属于冲突，需要刷新或让调用方决定。 |
| `InvalidArgument`、`OutOfRange` | 非法 ID、名称或分页参数可直接拒绝。范围越界须有权威边界作为依据。 |
| `Unavailable`、`DeadlineExceeded`、`OutcomeUnknown` | 读证据不足或权威库暂不可用时可返回 Unavailable。确认未生效且超时返回 DeadlineExceeded。可能已生效且时限内查不到决定时才向公开 SDK 交付 OutcomeUnknown。 |

- 控制操作按稳定的 `(scope, operation_id, method, args_digest)` 去重。结果未知时查询或重放原请求。能复用原决定就返回原结果，包括已分配的 ID、实际边界和各版本。在允许的重试时间后必须仍能拒绝陈旧请求，例如通过保留键、墓碑或已终止 epoch，不能清理一行就将重试当作新建。
- Blob Append 通过 SDK 的同步返回或异步回调完成。MS 在 Checkin、换段、关闭或接管时记录段边界，显式 Sync 另行确认可掉电恢复的前缀。若写入可能已生效且缺乏确定的副本回执，SDK 交付 `OutcomeUnknown`。仅凭段长度、页 CRC 或数据相同无法确认某一笔调用的结果。[SDK 完成语义](blob-sdk-and-metaserver.md#append-的完成语义)

## 实施顺序与放行条件

| 切片 | 验收后交付的能力 |
|---|---|
| 1. 对象、名称、读视图 | 用两台 MS 连一个私有 MySQL。争抢同名、最后解除与建链接并发、创建提交后断连接再通过另一台 MS 重试。验证实际短段分页、空对象和墓碑。 |
| 2. 三副本写入与接管 | 打通 Session、OpenWrite、AddChunk、CheckinChunk、CloseWriter，以及 CS 的持久写屏障。写者失联时先冻结原尾、核实副本，再允许下一代取得写权。计数验证同段 Append 和已缓存 PRead 在完成前均为零次 MS/RS RPC。 |
| 3. 持久边界、空间和修复 | Sync 成功后立即断电重启，读回仍保留的字节。交错执行 FTruncate、截尾、换段、删除与旧任务重放，验证实际起点、EOF、UID 和回收对象。物理 Seal/修复未确认时保持待办。 |

## 性能预算与实施验收

按 100 PiB **用户逻辑容量**、段实际平均 128 MiB 估算，有 838,860,800 个段、2,516,582,400 行三副本位置。短段会提高行数。连续的 1 GiB/s 顺序写，若全部是 4 KiB 用户调用，会产生 262,144 次调用/秒，而写满 128 MiB 的段只需约 8 次换段/秒。另计打开、关闭、会话续租、可选 Checkin 及故障恢复的负载。这是调用量估算，吞吐和 p99 需在实现后测量。已有索引实验覆盖段定位、盘清单、Trim 和任务领取。原实验中的逐批收据属于先前的方案。[历史 MySQL 索引实验](../benchmarks/2026-11-24/metaserver-index-probe.md)

| 门禁 | 检查方法 |
|---|---|
| 常规路径无控制面等待 | 预热三副本连接和读视图，用调用计数分别验证每个普通同步/异步 Append、命中范围的 PRead 在完成前均为 0 次 MS/RS RPC、0 次 SQL。人为延迟 Checkin，在租约和缓存仍有效时普通 I/O 继续。分别测 4 KiB QD1、64 KiB 并发和多个 Blob 的 p50/p99、数据拷贝与队列深度。 |
| 显式 Sync 和恢复 | 覆盖跨段前缀、已采用但仍在等待物理 Seal 的段、半满尾页同步后再次追加时掉电、回包丢失，以及截断后迟到的旧确认。用设备掉电模型验证每个成功屏障的前缀内容和映射。普通追加单独计数，频繁 Sync 时另测短段数量和确认延迟。 |
| 发号、名称和最后一次删除 | 多台 MS 并发领号，覆盖提交回包丢失、进程失联、切主和外集群相同裸序号。并发抢同名只产生一个绑定。覆盖建链接与最后解除并发、多个名称时 Delete 返回 Conflict、原名移除后写者仍可追加、改名目标已是同一对象的别名、名称复用后重放旧请求、创建回包丢失。验证跨页改名、空页与墓碑有区分。核对名称数、墓碑、回收意图和写者归属，后续 CS 数据调用不查名称。 |
| 用户成功追加可以找回 | MS 下界 10 MiB，三副本 11 MiB 且应用已经收到成功，杀 writer 和一台 MS。在不同 Fence/Seal 步骤重启 CS，将旧写包延迟到接管后。验证保住 11 MiB、旧 epoch 不能新增成功、已采用范围读回一致。再测只有一盘、长短分歧、UID 更换、迟到 Checkin 等场景。 |
| 开放尾、短段及跨段调用可解释 | 从其他进程读同段新增数据、读跨换段处、从空段重开、跨 128 MiB 段写 4 MiB 的中途故障。两份成功一份超时时覆盖原 writer 在线换段重试，并让旧回包迟到。验证已交付区间不丢且同一请求在最终 Blob 中只出现一次。对比 writer 失联时的接管与未决结果。看不到完整拓扑时不得虚报 EOF。 |
| 截断、重开与重试 | 分别在零、EOF、段边界和已封段内部截断，覆盖超出 EOF 和活跃写者尾部仍有 IO 的情况。让回包丢失、MS 重启，再从新 EOF 追加不同字节。重放同一截断操作必须保留新写。核对容量、映射长度、旧 Chunk 修复长度及延迟回收的目标实例。 |
| 头部释放、继续追加与重启 | 覆盖空对象、起点、段交界、EOF、越界、变长段及跳号的空段或候选。预置四个各 64 MiB 的段，传 150 MiB 后实际起点为 64 MiB，活跃写者下一笔仍从 256 MiB 开始。并发截尾或 Sync、回包丢失、MS 重启和后台回收重试后，从另一台 MS 验证原操作结果、最新起点、保留内容和被删除的实例。 |
| 已打开读句柄与新视图 | 一个 SDK 保持旧读句柄，另一个执行 Truncate、FTruncate 或 Delete。延迟回收，旧视图可能读到 CRC 正确的已移除字节。新视图按起点、EOF 或墓碑处理，跨越已释放起点的读取返回 `OutOfRange` 和零字节。在跨段读取中注入映射刷新和迟到的旧响应，验证同一结果使用相容的映射。另测 Chunk 内部权威 Trim 范围的填零与修复。 |
| 追加完成与未知结果 | 覆盖提交立即拒绝、内联与延迟回调、合批及跨段调用的独立输出、回包丢失、迟到回执和进程重启。验证拒绝时零次回调，受理后进程存活时恰好一次回调，只有最终成功才交付确认区间。无法裁决时返回 OutcomeUnknown。 |
| MS 和维护任务可重复执行 | 两台 MS 并发 Open/Add/Close，在事务两侧中断并重试，一次只分配一个后继。盘点包含旧 UID、未建成的计划和迟到 Create。覆盖与修复并发的 Trim、乱序 report 和墓碑的分页回收。测主库行锁等待、redo、任务积压和冷热索引。 |

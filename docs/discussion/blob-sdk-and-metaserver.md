# Blob SDK 读写路径与 MetaServer 分工

这是一份分布式 Blob 设计提案。普通追加完成于 ChunkServer（CS）的副本回执，已知范围的读取由 SDK 直接访问 CS。MetaServer（MS）负责写者、放置、段边界、Blob 尾部截断、头部释放和删除决定，并保存 Chunk 内部的 Trim 清单。当前仓库已提供 Blob SDK 门面、单盘 Chunk Client 和 RootServer（RS）成员服务。MS 的 Blob 数据服务及下述会话、换段、接管协议仍待实现。[现有 SDK 接口](../publish/sdk.md) · [MS 服务入口](../../src/metaserver/metaserver.cc) · [MS 接口与 MySQL 设计](metaserver-api-and-mysql.md)

## 前台调用路径

常规读写的计数以三副本、一个请求位于一个段、已打开句柄、路由和连接有效为前提。打开或换段按已有有效 SDK 会话核算。表中“轮”表示相互依赖的网络往返，三副本并发发送只算一轮。重试、后台续租、数据损坏和跨段另计。

| 场景 | SDK 的执行顺序 | 前台 MS RPC |
|---|---|---:|
| 首次按名称找对象 | `LookupBlobId` 取得该名称当前绑定的 ID，接下来按这个 ID 打开。已持有 ID 可直接打开 | 名称查询 1 次，打开另计 |
| 普通 Append | 使用本地写游标，将同一份数据并行写入三个 CS，核对三份成功回执后完成调用 | 0 |
| PRead 命中已知可读区间 | 选一份合格副本，校验读回的数据。命中权威 Trim 的部分由 SDK 填零 | 0 |
| 同一个开放 Chunk 在增长，读到了旧 EOF | 并行向原尾段的 CS 查询可读长度。覆盖请求就直接读 CS | 0 |
| 原尾段不足以覆盖请求、映射失效或缺段 | `GetChunks` 刷新所需映射。有新开放尾段时按需查询该段 CS，再读数据 | 通常 1，跨分页另计 |
| 首次写打开、换段、正常关闭写句柄 | 分别由 `OpenWrite`、`AddChunk`、`CloseWriter` 取得计划、采用旧边界或交还写权 | 各 1，建段另有 CS RPC |
| 显式 Sync | 写队列确定屏障切点，SyncWriter 先固定开放段边界，再收齐所需副本的持久化证据并登记可恢复前缀。同前缀的成功证据可复用 | 新的持久化边界需要 MS 确认 |
| FTruncateBlob | 按绝对偏移请求 MS 释放完整前段，得到实际可读起点。目标在开放尾且已有进度不足时，才需向 CS 核实落点。旧段随后回收 | 已采用段内 1 次 |
| Create、HardLink、Rename、Unlink、ListBlobNames、Stat、Truncate、Delete | 建立、移动和列出名称，以及解除非末个名称，只访问 MS。Stat 查询开放尾的当前长度时还需探测 CS。截断活跃尾或删除有写者的最后一个名称需完成写侧隔离 | 按操作计 |

```text
Append     SDK ---- Append(chunk_id, uid, expect_offset, writer_epoch) ---> CS A/B/C
           SDK <--- three matching receipts ------------------------------ CS A/B/C
           caller gets OK(offset, length)

PRead      SDK ---- PRead(chunk_id, offset_in_chunk, length) -------------> CS B
           SDK <--- verified bytes ---------------------------------------- CS B

Tail miss  SDK ---- GetChunkInfo -----------------------------------------> current CS replicas
               covered -> PRead
               still short -> MS.GetChunks -> new tail CS if needed -> PRead / current EOF
```

对于新的写句柄，MS 分配新的 ChunkId 和不复用的段序号，写者在三个指定盘上建好段并核对各自的 UID 后才接收数据。读句柄可看见计划，但仅凭目标已分配不能返回字节。正常建段的 MS 决定在写打开或换段时完成，不要求首次 Append 再向 MS 确认三份 Create。健康长写者可按时间或新增字节数合并 `CheckinChunk`，只提交已连续确认的进度。每盘保有自己的 UID，RS 的地址和连接由 SDK 缓存，绑定出错或连接连续失败时按现有规则刷新。[建段与对账](chunk-creation-and-reconciliation.md) · [单盘 Client 契约](../publish/sdk.md#target-binding-and-reconnection)

PRead 将用户缓冲区按段和有效范围切成视图，直接交给内部 Client 的 ReadChunkInto。命中 Trim 的子区间就地清零。有副本重试时，只有这次读取最终通过校验才交付缓冲区。写端对三个目标复用原始输入与偏移描述，性能验收分别计 SDK 新增的复制字节和现有传输/CS 的复制字节。[单盘数据接口](../publish/sdk.md#chunk-operations)

## 写入、读取与持久化位置

下面的位置均为自 Blob 创建时的零点起算的绝对字节偏移。CS 返回 Chunk 内偏移，SDK 加上该段实际起点进行换算。

| 值 | 谁维护 | 可用来做什么 |
|---|---|---|
| `first_valid_offset` | MS，在对象创建时置零，头部释放时推进 | 当前视图最早可读的位置，保留数据的偏移按原值解释。 |
| `sealed_prefix_end` | MS，在换段、关闭、接管或截尾决定提交时持久化 | 已采用且保留的段覆盖 `[first_valid_offset,sealed_prefix_end)`。显式截尾可缩短该区间。 |
| `checkin_end` | MS，对当前写者和尾段持久化的已确认进度 | 活跃尾段的恢复下界。最新一次写成功可以远在其后。新段的初值是其逻辑起点。 |
| `writer_acked_end` | 写者 SDK | 连续满足写入策略的末尾。分配给排队请求的 offset 单独维护，排队不能推进成功水位。 |
| `visible_end` | 读者 SDK，根据已采用边界、开放尾段副本和缓存视图计算 | 此次可以尝试读到哪里。其他读者可看到未向写者回报成功的开放尾字节。接管可能舍弃这些字节。 |
| `synced_end` | MS，根据当前映射的副本持久化证据提交，写者通过显式 Sync 获取 | 已确认可经掉电恢复的绝对末尾。只保护仍保留的字节。若新起点已越过该水位，旧屏障覆盖的保留字节数为零。截尾时同步裁剪下界并隔离旧版本的在途报告。 |

举例，MS 已登记 10 MiB，写者将三个副本写到 11 MiB 并收齐成功回执，此时即可向应用返回。另一进程此前只看到 10 MiB，读 2 MiB 处无需刷新。读 10 MiB 处可向原 CS 发现新增的 1 MiB。若写者在下次 Checkin 之前退出，接管必须调查副本并保留已确认区间。直接把旧尾段封在 10 MiB 会丢失用户已收到成功的后缀。

## 公开 SDK 契约

已确定的签名、参数、错误、名称与句柄的生命周期集中在一份接口清单中。本文保留它们在 SDK、MS 与 CS 间的执行时序。[Blob SDK v1 接口定稿](blob-sdk-api.md) · [当前安装包](../publish/sdk.md#blob-interface)

### 多个名称指向同一个 Blob

首版一个集群一个命名空间。名称按 1 至 255 个非 NUL 字节精确匹配，可包含斜线，大小写和尾随空格有意义。每个名称直接映射到一个 BlobId。应用持有 ID 后，建链接、开句柄及后续读写直接使用这个身份。SDK 通过 MS 强读查询名称的当前绑定，旧名被另一对象复用后，只有新的名称查询会得到新 ID。CS 数据请求沿用 ChunkId 和既有实例校验。[名称表与 BlobId 分配](metaserver-api-and-mysql.md#名称索引和对象身份)

| 操作 | 当前绑定 | 调用方能观察到什么 |
|---|---|---|
| 以 `logs/a` 创建 B，写者按 B 打开，再执行 `HardLinkBlob(B, "logs/b")` | `logs/a → B`，`logs/b → B` | 两个名称解析出的 ID 相等。另一个 SDK 经任一名称申请写权都遵循 B 的同一写租约。读者按通常的可见范围发现追加数据。 |
| `RenameBlob(B, "logs/b", "logs/c")`，再 `UnlinkBlob(B, "logs/a")` | `logs/c → B` | 初始名称可以移除。已有句柄继续读写 B。此时可用 `logs/a` 创建全新的 C，迟到的 `UnlinkBlob(B, "logs/a")` 不能解除 C 的绑定。 |
| 对 B 执行 Truncate，再 `UnlinkBlob(B, "logs/c")` | B 的名称数归零 | 截断作用于 B 的共享地址空间。最后一个名称解除时公布墓碑，新打开 B 返回 `NotFound`。旧读视图和在途写遵循下文的删除边界。 |

持有 ID 的调用方若遇到 `DeleteBlob` 返回 `Conflict`，可用 `ListBlobNames` 查出当前绑定，选定名称后再解除。并发方可能继续建链接，每次解除都由 MS 重新核对。批量建立链接可在有批量调用需求时再定义逐项状态。C/C++ 的 `BlobStat.link_count` 记录名称数，名称本身通过分页查询取得。

### 追加、跨段与失败

1. 同一 Blob 的写队列同时限制深度和借用字节数。低并发有请求就发，高并发按连续 offset 合批。各盘复用现有 Client 的单 Chunk 有序写队列，可并行向不同盘、不同 Blob 投递。SDK 按连续的三副本成功前缀交付结果。首个未决批次挡住该 Blob 后续的成功通知。写句柄可直接将本地已确认游标用于同一有效视图内随后的 PRead。[已有组批与单写调度](../../src/client/client_core.cc)
2. 用本地预留末尾检查整笔是否超过 Blob 容量，先验证末尾合法，再比较 `length > capacity - reserved_end`。越界整笔拒绝，避免写出一半才发现必然超限。沿用单次 16 MiB 软提示、64 MiB 硬上限。普通零长追加排到前序写之后，返回已确认末尾，毋须访问 CS 或 MS。
3. 默认三台不同节点全确认。每次发送都携带目标盘、该盘的 Chunk UID、Chunk 内 `expect_offset`、writer epoch 和请求标识。SDK 逐份核对收到的目标、实例、起点、长度和请求归属。不同端点返回重复 slot 不得重复计数。数据缓冲区在并行写期间只读，可由多个发送描述复用。现有 CS 已校验 UID 和 offset，分布式 epoch 与回执绑定仍须接入。[本地 Append](../../src/chunkserver/local_chunk.cc) · [现有副本确认函数](../../include/kytestore/blob/replica_append.h)
4. 以 128 MiB 段为例，从 127 MiB 追加 4 MiB，先完成旧段的 1 MiB，经 `AddChunk` 换段再写余下 3 MiB。只有两部分都成功才向应用返回 `OK(127 MiB, 4 MiB)`。如果后半段失败，读者仍可能读到前 1 MiB。跨段调用没有整笔原子可见性。
5. 明确未投递可在时限内按原意图重试。部分副本成功时，如果 writer 仍持有有效写权、能证明自己的连续确认边界且保有原缓冲区，可按下表换段重试。数据可能已写入但最终结果无法确认时，SDK 返回 `OutcomeUnknown` 和底层 cause，停止推进这个尾段。只有最终 `OK` 时，调用方才能采用 `out.offset/length`。普通追加沿用现有 CS direct I/O 完成契约，Seal 有自己的刷盘边界。[本地持久化语义](../publish/sdk.md#chunk-operations)

| 两份成功、第三份超时 | 处理 |
|---|---|
| 原写者在线，仍在处理同一调用 | 停止向旧段投递，封住该发送代次的回调，确定所有已交付或已连续确认的字节。按这一边界用同一 operation_id 执行 AddChunk。只有 MS 确认旧边界和唯一后继后，才将尚未确认的后缀按原 Blob offset 写入新段，保留已经确认的前半段。迟到的旧回执不得推进新批次，各发送方最后一次访问借用内存后才能完成用户回调。 |
| 写者丢失游标、租约或无法确认换段是否成功 | 查询原控制操作。无法确定就返回 OutcomeUnknown。接管方先冻结旧段和核实副本，再决定边界。应用重新调用 Append 会发起另一笔写，可能把同一份数据追加两次。 |

### Append 的完成语义

两种追加方法共用 `BlobAppendResult`，其中 `offset` 是本次写入的 Blob 起点，`length` 是本次确认的长度，单位均为字节。

```cpp
Status Append(std::string_view data, BlobAppendResult& out);
Status AppendAsync(std::string_view data, BlobAppendResult& out, BlobCompletion& done);
```

| 调用方观察到的时点 | 行为 |
|---|---|
| 同步 Append 返回 | 返回最终状态。成功时可立即使用 `out.offset/length`。 |
| 异步提交被拒绝 | 直接返回错误，请求未投递，没有后续回调。 |
| 异步提交返回 `OK` | SDK 已受理请求。`Done(final_status)` 恰好调用一次，也可能在提交函数返回前执行。SDK 在调用 `Done` 前写好结果，只有最终成功时区间才有效。输入缓冲区、输出和回调对象按异步约定保持有效。 |

应用若要稍后消费结果，可在回调中写入自己的请求对象或完成一个 future。SDK 按现有队列限额管理在途请求，使用内部请求标识关联副本回执、拆段和重试。交付完成后即可回收单笔请求记录，写者只保留后续 Checkin、换段和 Close 所需的连续确认边界及副本证据。

若回包丢失且 SDK 用尽安全重试后仍无法裁决，两种入口均将 `OutcomeUnknown` 作为最终状态交付。应用重新发起 Append 可能造成重复追加。进程退出前未收到完成通知时，重新打开 Blob、读取数据或观察 EOF 都无法普遍判定原调用的结果。创建和其他控制面变更共用 SDK 内部操作号，同一次公开调用的自动重试沿用该号。[MS 控制操作的重试](metaserver-api-and-mysql.md#操作结果与重试)

## 读取、截断和删除的边界

- 读缓存按 Blob、段、放置版本和 Trim 版本保存可读区间，并限制条目数和总字节数。命中覆盖区间就读一份副本。为了发现增长，并行查询当前尾段各 CS 的元数据。建议首版允许一份同代、健康且可读长度已覆盖请求的副本立即供读，由数据读取核实页 CRC。也因此，只有一份写成的未确认字节可能短暂可见。较短的单盘返回不能决定 EOF。原尾不够时先刷新 MS。若仍为同一开放尾段，Replica3 至少取两个不同 slot 的合格观测，Replica1 取该段唯一同代实例的观测。用已观察到的最大可读长度判断本次短读或 EOF，结果须覆盖已知成功下界。证据不足返回 `Unavailable`。CRC 失败先查有无新的权威 Trim 或放置，再换合格副本。只把 MS 清单授权的区间填零。
- 头部释放、尾部截断及删除都允许旧读视图自然失效，期间仍可能读到已移除的数据。新打开和已刷新的句柄按同一版本的可读起点和 EOF 裁剪读取，遇到墓碑返回 `NotFound`。若 PRead 的起点在已释放前缀内，即使请求跨入保留区也返回 `OutOfRange` 和 0 个有效字节。跨段刷新发现映射变更时，按新视图复核整次范围。迟到的旧映射不能覆盖已观察到的新版本。
- Chunk 层另有仅限已封段的内部 Trim。它按每页 4082 个逻辑字节向内取整、保留最后一页。MS 保存权威丢弃清单，修复同时取得清单和同代拓扑。读者仅对权威清单内的可见区间填零。这个协议独立于 Blob 长度变化。[Chunk Trim 协议](trim-discard.md) · [修复 Client 契约](../../include/kyte/repair_client.h)
- 解除非末个名称只提交名称变更。删除最后一个名称时，MS 在同一事务解除绑定并持久化墓碑，阻止新打开、轮换和续写。若旧写者仍可能收齐成功回执，先对旧计划建立写屏障才返回 `OK`。合并同一操作的重试。物理回收由后台按 ChunkId、各盘 UID 和决定版本执行，无需等待旧读句柄关闭。本地副本拒读或消失后，SDK 按正常读错误路径刷新。无法取得可校验数据或权威决定时，返回相应错误。

### 尾部截断

例如 `abcdef` 截到 3 字节后，新视图读到 `abc`。重新打开同一 Blob，追加 `XY` 的起点为 3，内容变为 `abcXY`。三副本按字节精确截断。目标等于已核实的 EOF 时数据不变，超过 EOF 或低于 `first_valid_offset` 返回 `OutOfRange`。截到 `first_valid_offset` 会清空保留数据，下一写者从这个绝对位置开始。首版分布式 EC 数据服务仍待实现，后续 EC 截尾需校验条带对齐并明确拒绝不满足条件的长度。

存在活跃写者时，MS 记录截断意图和旧写代次，隔离在途写并核实稳定边界，再按原操作 ID、写代次和尾段版本确认。只有新 EOF 和映射已持久化才能返回成功。后续写打开使用新写代次和新 ChunkId。当切点落在已封 Chunk 内，MS 缩短该段向 Blob 暴露的长度，保留原 Chunk 的封存长度和修复依据。完全移除的段后台回收。读者始终按映射长度限制底层读取，避免原盘仍在的后缀出现在新视图中。[MS 截断事务](metaserver-api-and-mysql.md#关键事务)

### 头部释放

MS 按实际段边界选定目标及其前一个有效段。只有更早的整个段退出映射。MS 在同一次提交中发布新的可读起点和映射版本，并登记后台回收工作。现有写者继续使用原写代次、尾段和游标，普通 Append 和命中读缓存的 PRead 维持原有直连 CS 路径。换段或 Sync 与头部释放并发时，按新映射复核仍保留的范围和原写者归属。Chunk 内部的页级 Trim 清单只用于仍被映射的范围。[公开偏移与边界约定](blob-sdk-api.md#头部释放的偏移规则) · [MS 事务](metaserver-api-and-mysql.md#关键事务)

## 写者失联与尾段接管

正常换段或 Close 使用当前写者排空后提交的连续回执边界。正常换段先结算旧段，返回新计划后可并行封旧段、建新段。异常接管发生在写者失联、租约失效或尾批结果未明时。

1. MS 持久化 `Recovering(recovery_id, old_epoch, old_plan)`，冻结旧写者的控制操作。读者仍可读取已采用段。新写者等待，只影响这个 Blob。
2. 对原计划的盘发 `FenceTail(chunk_id, uid, old_epoch, recovery_id)`。CS 停止受理旧写，收敛先前已投递的 I/O，持久化屏障后返回稳定可读长度、UID、健康状态和屏障版本。仍挂起或有校验错误的盘不能出具完整证据。屏障在 CS 重启后仍生效。现有 `GetInfo` 再 `Seal` 之间容许旧写插入。现有 `MarkReadOnly` 代表损坏，需为正常隔离定义独立语义。[现有 CS 生命周期](../../src/chunkserver/local_chunk.cc)
3. 三副本全确认策略下，首版保守采用至少两个不同原始 slot **已经冻结、最终长度相同、候选后缀内容相符**的长度。对于有疑点的后缀按逻辑用户字节复核，按范围分批，跨盘本地 UID 可以不同。一致长度还须覆盖最新持久化下界及已知成功回执。只剩一个可信副本或长短分歧无法裁决，就保留 Recovering 并重试。不能降到 Checkin 长度来强行完成。例如以 MiB 为单位，三个可信观测为 `12/12/10` 时可采用匹配的 12，`10/12/离线` 时继续等待。这里依赖三副本全确认和仍有足够完好副本的故障模型。缺少客户端成功回包的字节也可能被采用。
4. MS 用 recovery_id 和旧代次做条件事务，一次固定旧段长度、封存版本、待办和写权状态。然后才向 CS 发送可能裁尾的 Seal，短副本按既有流程修复。后继写者使用新 epoch、新 ChunkId，从已采用边界继续。迟到的上代数据无法进入新段。中途 MS/CS 重启时按持久状态和同一 recovery_id 继续。

## 范围与验收

首版默认 Replica3，Replica1 用于显式单副本测试。Replica1 的异常尾部只能由该盘成功冻结并验证，失盘即无法裁决。EC 分片的可重建门槛、Append 成功门槛以及未对齐尾条带的处理需要独立设计。为非对齐 EC 准备候选段再 CommitChunk 的协议留到 EC 阶段。已有 EC 修复组件继续按既有契约使用。[MS 事务与测试清单](metaserver-api-and-mysql.md)

## 放置所需的 CS 到 RS 容量上报

1. **一次采样，一条心跳。** 沿用可配置的 60 秒默认周期。CS 在盘 owner 上读取已有计数器，冻结磁盘观测、`session` 和 `heartbeat_sn` 后再通过 Client 发送。观测包括 SPDK 可用总量、空闲物理字节数、逻辑已用字节数、逻辑容量合计、停止写入水位和当前是否可接收新写入，带显式的已知/未知状态。薄分配允许逻辑容量合计超过物理总量。上报不遍历 Chunk 或 spdk blob。高频性能指标继续走 metrics 通路。[空间统计](../../include/kyte/chunk_types.h) · [现有水位判断](../../src/chunkserver/local_chunk.cc)
2. **一次事务，一份回执。** 扩展共享 Report、Wire、Mock、MySQL schema 和磁盘查询结果。RS 在主库锁定磁盘行，验证 node/disk、端点和当前会话，将租约、已接受序号、完整观测和数据库接收时间原子更新，再返回 `{session, accepted_sn, remaining_lease_us}`。同会话同序号同内容返回原决定和剩余租期，同序号不同内容或较旧序号返回冲突。重试同一条心跳时整个采样保持不变。新会话从自身样本开始，后台查询不能把旧会话的可写状态算给新持有者。
3. **选盘和诊断各用恰当的时间点。** MS 通过分页 `ListDisks` 选择租约有效、观测新鲜且可写的候选盘。未知或超时的采样使该盘退出新分配，已有副本仍可经有效路由读取。按盘诊断能查看最后成功报告及其时间，即使当前已经离线。RS 宕机、只读主库、丢失 COMMIT 回执时，Client 跨 RS 重试，CS 维持已有租约规则。已确认样本可被更高序号替代，RS 只保存最新值。CS 在实际 Create/Append 时再次执行本地容量准入。
4. **部署与验收。** schema 升级时旧行的新增字段初始为未知，下一次成功上报填充。同步更新协议版本和定长帧上界测试，按最新协议部署。现有内部 RPC 面向可信网络。需要验证上报者身份的部署使用节点凭据或双向 TLS，将认证主体与 node_id 绑定，再允许首次注册。将乱序、重复且内容冲突、盘挪节点、RS 或 MySQL 重启、断网后水位变化加入 `rootserver_chaos`。每次都从另一台 RS 比对已确认序号、会话和整组统计，确认无法取得新鲜观测时不会选盘。[当前 RS 契约](../publish/rootserver.md) · [现有 RS 进程测试](../../tests/ut/run_rootserver.py)

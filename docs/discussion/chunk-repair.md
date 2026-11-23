# Chunk 副本修复

上层按逻辑 `chunk_id` 提供权威封存版本和副本拓扑。对本机已知的损坏，maintainer 按持久化损坏信息选择原位修页、补尾或整块替换。目录中完全缺失的副本由上层显式请求安装。目标 ChunkServer 在存储 owner 上固定损坏副本或预留目录名额，复制健康副本或在本地重建 EC 分片。每个节点自行生成并校验物理实例 `unique_id`。[接口类型](../../include/kytestore/client/types.h) · [修复执行器](../../src/chunkserver/chunk_repair.cc)

当前的拓扑 revision 可用于发布前复核。源页 CRC 和目标回读只能确认实际选择的输入按原样传输及落盘。若上层给出不同代的 EC 分片，目标可能成功发布错误的重建结果。在分布式自动修复上线前，需要在封存时建立可信的条带版本及分片内容摘要，供目标在发布前核验。[可复现的版本混用实验](chunkserver-reliability.md#2026-11-20-副本修复与删除重试)

## 调用契约

| `InternalChunkClient::Repair` | 输入条件 | 成功后的可见结果 |
|---|---|---|
| `Pages` | 目标已封存且为 `broken_readonly`，损坏原因只有页 CRC，本地 EOF 与权威 EOF 一致。由 `first_page` 和正数 `page_count` 指定的范围必须完全落入一段已记录的坏页。目标仍在等待启动后的自动复查时返回 `Busy`。 | 在原 spdk blob 覆盖指定数据页，重建本地页头、CRC 和符合相邻页顺序的写序号，回读整个范围。逻辑 EOF 和实例 ID 保持原值。仅剩这一处已知损坏且全块复核通过时发布健康 Sealed，其余损坏保留。 |
| `InstallReplica` | 目标 ID 在目录中不存在，拓扑确认了正数 revision 和最终 Sealed 状态，页范围为零 | 先预留 ID 和元数据配额，复制到本机新 UID 的 spdk blob，回读后以一条 Install journal 记录发布。构建期间 GetInfo/Read 返回 Busy，已有记录（含墓碑）返回 AlreadyExists。 |
| `MissingTail` | 目标已持久化封存决定，仅缺少可信 EOF 至最终长度的后缀 | 从可信 EOF 所在页开始向匹配 revision 的健康源取数，共用边界页先逐字节比对已发布前缀。写入、footer 与回读校验完成后发布 Sealed。 |
| `WholeChunk` | 目标为 `broken_readonly` 或 `broken_not_available`，两个范围字段均为零 | 在独立 spdk blob 中重建权威 EOF、状态和内容，完整回读后一次切换。逻辑 ID 保持原值，物理实例取得新的 `unique_id`，对上层返回 `published=true`。 |

页号从 0 开始计数，跳过 Chunk header。V7 每张 4 KiB 物理页承载 4,082 B 用户数据。因此第 1 张数据页（页号 1）的用户 offset 为 4,082。最后一页可以不足 4,082 B，计入回执的只有有效字节。修复被截短的 EOF、错误的 footer 或不可读设备实例时应选整块。整块替换期间需要可容纳第二份实际分配数据的空间。[V7 页格式](../publish/chunk-layout.md)

```cpp
ChunkRepairRequest request{chunk_id, RepairKind::Pages, first_page, page_count};
ChunkRepairResult receipt;
return client.Repair(request, receipt);
```

代码中的 `client` 连接到目标 ChunkServer。整块修复使用 `{chunk_id, RepairKind::WholeChunk}`。回执包含本机最终实例 `unique_id`、已校验的用户字节数 `verified_bytes` 和是否发布新实例 `published`。`GetReplicaInfo` 可以独立查询诊断信息。健康目标返回 `Conflict`，删除中的墓碑返回 `ChunkDeleted`，目录释放后返回 `NotFound`。同一逻辑 ID 可在删除后重新创建。未来 MetaServer 若复用 ID，需要在重用前取消旧任务，或给队列任务绑定集群逻辑代次。[内部 Client](../../include/kyte/internal_chunk_client.h)

## 数据从哪里来

`RepairTopologyClient::Resolve(chunk_id)` 返回逻辑 revision、权威 EOF、容量、修复后状态、seal time、副本类型、目标分片号、候选源和已确认的 discard 范围。每个源给出节点地址、逻辑 Chunk ID 和分片号。目标校验源端打开后返回的状态和几何信息。各节点用各自的 UID 校验本地页身份，EC 各分片属于同一编码版本的保证由拓扑提供方负责。[可注入的 Client 接口](../../include/kyte/repair_client.h)

- 普通副本从一个健康、同逻辑 ID 的源读取。遇到无法打开或描述不符的源会尝试其他候选。已经开始复制后发生源端错误，本次返回错误，由调用方安排重试。
- EC(6,3) 若有目标分片的健康副本，可以直接复制；否则从六个不同分片读取相同的分片内字节范围，在目标端重建。数据分片编号为 0–5，校验分片为 6–8，采用 GF(256)、多项式 `0x11d`、系统码 Cauchy 矩阵。按窗口逐个读取分片并累加到目标 DMA 页，只需一个额外的源窗口。范围修复只读取指定范围。[EC 实现](../../src/chunkserver/ec_repair.cc)
- 源端 `OpenReplica` 将读视图绑定到内部 RPC 连接，固定物理实例和 EOF。活跃视图期间该 Chunk 的 Append、Seal、Trim、Delete 等修改会失败，普通读取和其他 Chunk 可继续。每次源读都校验页 CRC 及页写序号；对源端已 Trim 且权威清单未覆盖的页返回 CrcFailed。关闭连接或空闲视图超时即释放。对热点 Writable 源可优先选其他副本。

测试可分别注入内存中的元数据 Client 和副本数据 Client。独立进程也可用 `--mock-repair-topology=/path/to/topology` 给正式 ChunkServer 装载一份启动时读取的快照。每行是一组目标和一个候选源，支持 `#` 注释。未配置拓扑时，内部修复控制请求返回 `Unavailable`；源端的描述查询和读取仍可使用。节点间地址使用 `--listen-address=<IPv4>`，默认监听回环地址。[启动适配器](../../src/service/mock_repair_topology.cc)

```text
# target_id EOF capacity state seal_time profile target_shard source_ipv4 port source_id source_shard revision discarded_pages source_node_id source_disk_id
42 12000 134217728 sealed 1700000000 replica_3 - 127.0.0.1 21002 42 - 17 1+1 aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
```

末两列填源 CS 实际注册的 node_id 和 disk_id。IP 和端口是初始地址，握手核对这对身份后才能打开源视图。源盘换地址时，接入的 RootServer Client 可以按同一对 ID 重新解析地址。[修复源连接](../../src/client/replica_client.cc)

## 发布、读取和崩溃恢复

目标盘一次执行一个修复，普通读请求通过已有 RTC / SPDK owner 路径。页修复允许读者并行按页校验；跨页并发读取可以看到新旧页的组合。修复失败或超时时可能已覆盖部分页，Chunk 保持隔离，调用方可以重新修复同一范围。任一页校验失败，读操作向调用方返回错误。

整块替换的发布点是 `chunk_op_journal` 中带有旧、新 `unique_id` 的 Replace 记录。数据复制并同步后，依次核对源与目标用户数据 CRC32C、逐页 CRC/写序号和 Chunk header、EOF 或 footer。发布之前或已进入读取的请求均持有确定的物理对象，跨越切换点的一次读只会使用一个实例。切换后新请求直接获取新对象。现有 maintainer 的 Recovery 任务等待旧实例的最后一个读完成，随后回收，磁盘上中断的临时实例也经同一入口处理。[对象生命周期](../../src/chunkserver/local_chunk.cc) · [journal 回放](../../src/chunkserver/chunk_journal_reader.cc)

| 停机或错误发生点 | 恢复与重试 |
|---|---|
| 新对象复制、写同步或回读中断，Replace 尚未持久化 | 旧实例继续生效，临时对象进入回收。目标原先可读的部分仍可读取。同一目标的上一次临时对象或旧实例尚待回收时，新的整块修复返回 `Busy`，限制失败重试的磁盘占用。 |
| Replace 已持久化、内存目录尚未发布，或确认回包丢失 | journal 回放选中新实例。收到 `OutcomeUnknown` 后，调用方查询目标描述并按权威状态、EOF 和所需数据范围核对。已恢复健康的目标收到重试会返回 `Conflict`。 |
| 已发布、尚有旧读或旧对象未删除 | 新请求走新实例。重启时由 checkpoint 和 journal 选中权威实例，再回收未被选中的修复对象。 |

安装与替换共用一个构建过程。目标盘先检查每个数据窗口的页 CRC、位置、本机写序和源数据校验值，再检查本机 header 与 footer。发布前再次查询逻辑 revision、EOF、目标状态、创建参数和 discard 范围。任一项变化即返回 Conflict，暂存对象交给 maintainer。Install 记录要求回放时目录为空，Replace 记录要求旧 UID 正好是选中的损坏实例。线上收到 OutcomeUnknown 后查询 GetReplicaInfo，结合逻辑版本和内容核对结果。[发布实现](../../src/chunkserver/chunk_repair.cc) · [回放规则](../../src/chunkserver/chunk_journal_reader.cc)

discard 清单只随本次权威修复计划传输。`-` 表示没有已确认的范围，`1+2,5+1` 表示从页号 1 开始的两页及页号 5。范围须排序、互不重叠，共计最多 1,024 段，保留最后一张数据页。整块修复和安装跳过这些源区间，并在目标端逐页回读验证全零。回执 verified_bytes 包含已核验的空洞字节。原位页修复若与清单重叠，返回 Conflict，由调用方缩小范围或选择整块修复。[修复计划](../../include/kyte/repair_client.h)

上层判定一个本地健康 Sealed 副本的内容与权威副本有分歧时，内部 Client 可发起 `Quarantine(chunk_id, revision, observed_chunk_journal_sn)`。服务端分别检查拓扑版本和当前本机观察，持久化 Sealed + BrokenNotAvailable 后拒绝读写。旧观察在替换或删除重建后返回 Conflict。普通 Append 的 expect_offset 不匹配仍只返回 OffsetMismatch。修复请求按逻辑 ID 路由，物理 UID 由各节点独立生成。[内部 Client](../../include/kyte/internal_chunk_client.h)

数据页和 footer 使用 V7，journal 与 chunk_meta_checkpoint 使用 V13。每条快照记录为 256 B，包含封存决策、只读边界、损坏范围与待确认写入的证据。

## 资源与观察

每个目标盘只有一个修复名额，重复提交及与同 Chunk 修改冲突时会被拒绝。拓扑控制请求完成准入和 CRC 校验后释放前台请求名额。普通复制将 TCP 负载接收到目标 DMA 页 payload 的 iovec，EC 重建额外使用一个窗口。盘 I/O 按已有批深提交，EC 计算与带宽等待均可协作让出 owner。没有为磁盘 I/O 新建 OS 线程。

| 参数 | 作用 |
|---|---|
| `--repair-window-pages` | 默认 1,024 张数据页，约 3.99 MiB 用户数据，最大 4,096 张。此参数限制目标工作窗口，源读取和盘提交再分成最多 256 KiB 的小批次。 |
| `--repair-io-mib-per-second` | 默认每进程 128 MiB/s，取值 1–4294967295。巡检、源端读盘及发送、目标接收各源、目标写盘与回读共用同一个预算。 |
| `ChunkRepairRequest::timeout_us` | 单次修复的总预算，默认 300 秒，最大 3,600 秒。普通前台 RPC 的超时独立配置。 |

Prometheus 指标按 `kind=pages|whole|install` 统计尝试、成功、已校验字节及总耗时，RPC 指标按各内部操作记录请求量、错误和延迟。修复日志含目标 ID、原 UID、类型、范围、返回码和新 UID，回收失败时记录物理实例。[指标编码](../../src/service/metrics_encoder.cc)

## Maintainer 巡检

`repair_scrub` 默认每 10 ms 唤醒一次，在原 Photon owner 上处理一个 header 检查或一个连续数据窗口。普通 RPC 不获取巡检锁。扫描使用两个定长游标，健康 Chunk 按物理页推进，已损坏的 Chunk 通过独立的目录游标提前找到。每个游标每次最多查看 64 个目录槽，每次数据读取默认最多 32 页（128 KiB），上限 64 页，同时受后端批大小约束。目录快照和每个 Chunk 一条的待修复队列均无需维护。

Writable 检查本地身份、已发布区间和尾页，Sealed 另外检查 footer。两个窗口间保留上一个有效页的写序号。封存 Chunk 内部全零页按现有 Trim 契约跳过，最后一页继续校验。每次 I/O 返回后复查 UID、生命周期和相关修改，尾页若已被 Append 延长，留到下次巡检。CRC 错误和写序号倒退进入 BrokenReadOnly，后者还收紧可读边界。丢失物理对象或 spdk blob 设备错误按现有规则隔离。

前台准入达到半数、盘或 DMA 排队、槽位用满时，该轮全部让出。只有连续一个巡检周期间没有新准入的请求，且当下没有前台请求或盘 I/O 在途，才启动健康 Chunk 的扫描。其余时刻保留游标，等待下一个空闲周期。已知损坏实例仍可在有余量时发起有带宽上限的修复。前台持续满载期间，巡检完成时间会延长。后台传输等积分只挂起当前协程，按最多 256 KiB 的小批次公平排队。巡检取不到积分即留待下一轮。单进程修复速率同时约束入站与出站数据，默认最多积攒 256 KiB 突发额度。计费以用户负载和软件提交的物理数据页为单位，含 header/footer 检查的预算。spdk blobstore、文件系统和设备产生的额外元数据、flush 与写放大由设备决定。单副本整块复制在目标端接收一份、写一份、回读一份，128 MiB/s 预算下用户数据的理想上限约 42.6 MiB/s。六源 EC 重建在目标进程按六份接收量计费。

巡检将页 CRC、写序回退、footer、缺尾和设备错误写入 Chunk 元数据。每个损坏实例最多记录八个合并页段，超过上限升级为未知范围。拿到封存目标后，maintainer 对单纯缺尾使用 MissingTail，对已封存且仅有已知坏页的实例做 Pages，其余故障按 WholeChunk 处理。页修复保留本地 UID，最后一处已知损坏修复后验证整个已封存实例并复核权威版本。完全缺失的目录记录由上层清单发起 InstallReplica。

OpenMetrics 导出 `scrub_pages_total`、`scrub_defects_total`、`scrub_deferred_total`、自动修复的尝试/完成/失败，以及按 `operation` 分组的 `repair_charged_bytes_total` 和 `repair_wait_seconds_total`，前缀均为 `kytestore_chunkserver_`。通过 `GET /config` 查看预算与巡检周期。[在线配置](online-parameters.md)

# 单机 Chunk 模型与恢复约定

2026-11-20 核对单机实现。本文记录当前目录状态、API 行为与重启恢复约定。
目标是在不增加普通数据 IO 的日志与同步成本的前提下，重启后尽最大努力恢复可用数据。

## 名词

| 名称 | 定义 | 持久化与权威关系 |
|---|---|---|
| `Chunk` | 按逻辑字节定位写、追加和读取的数据单元。底层可以是文件或 spdk blob | 永久头页、数据页和封存 footer 存在物理存储中 |
| spdk blob | Blobstore 管理的物理对象。一个使用 SPDK 后端的 Chunk 将数据页和 footer 写在同一对象内 | 映射属性保存 Chunk ID、创建标识和 CRC32C。[创建与恢复](../publish/chunk-layout.md) |
| `ChunkMeta` | 一个 Chunk 的目录记录：ID、状态、物理映射、逻辑长度、seal 时间、最后生命周期 chunk_journal_sn | 常驻内存，生命周期由 `chunk_meta_checkpoint` + journal 重建；Writable 长度需恢复时重新观察 |
| `ChunkMetaStore` | 管理全部 ChunkMeta 的内存目录 | 对应当前 `MemoryLocalKV`；不保存用户 tail 数据 |
| `chunk_meta_checkpoint` | Chunk 元数据目录在一个生命周期截止 chunk_journal_sn 的快照 | 文件名为 `chunk_meta_checkpoint.<generation>`。与 `chunk_op_journal` 一起恢复目录，Writable 长度仍需在启动时检查。 |
| `ChunkOpJournal` | 生命周期操作日志 | 记录 Create、Seal、隔离、恢复复查、整块替换、安装、Delete 和墓碑释放。每条记录有 chunk_journal_sn、身份和 CRC。普通 Read / Append 不写日志。 |
| `ChunkTailCache` | 可重建的干净尾页缓存 | 有容量上限，按需缓存、LRU 淘汰；不要求每个 Chunk 常驻一页，也不承担持久化职责 |
| `ChunkHeader` | 标识本次创建的盘上记录 | 所有后端在物理第 0 页保存版本、ID、unique_id、创建时间、容量、分配策略、副本类型、EC 分片号和 CRC32C。 |
| `ChunkFooter` | Sealed Chunk 的固定长度校验记录 | 至少含 Chunk ID、format version、logical size、seal time、footer CRC32C |
| `chunk_id` / `unique_id` | 前者标识上层逻辑 Chunk，后者标识本节点一次物理创建 | 同一逻辑 Chunk 的不同副本各自生成随机非零 64 位 UID。页修复沿用 UID，整块替换或删除后重建会生成新 UID。 |
| `observed_size` | 根据当前物理内容恢复出的逻辑长度 | 不等于客户端成功收到 ACK 的最后 offset |

`chunk size` 默认指逻辑 payload 字节数。`physical size` 包含页头、padding 和 footer；
`capacity` 是 Create 指定的逻辑增长阈值，`preallocate` 指定是否预留物理空间。一次 Append 可跨过阈值，此后拒绝继续增长。内部覆盖只作用于已发布 EOF 内的字节。Chunk ID 列表来自
`chunk_meta_checkpoint` + journal。spdk blob xattr 可以保存和验证物理映射，不能单独把未被目录记录的 spdk blob 收编为正常 Chunk。

代码命名逐步迁移：`ChunkState` 保留状态字段含义，`KVRecord` 对应 ChunkMeta，
`MemoryLocalKV` 对应 ChunkMetaStore，`PhotonChunkMetaCheckpoint` 实现 `chunk_meta_checkpoint`，
`PhotonChunkJournal` 对应 OpJournal 的当前实现。无需为了统一名词一次性改动 wire/磁盘格式。

## 单盘估算基线

后续单盘容量、Chunk 数和重启读量估算统一使用一块标称 **8 TB SSD**（8,000,000,000,000 字节，约 7.276 TiB），每个 Chunk 的用户可见 `capacity` 为 **128 MiB**（134,217,728 字节）。实测记录单独注明测试介质与对象规格。

每个 4 KiB 数据页可存 4082 字节用户数据。128 MiB 需要 32,881 个数据页，另有永久头页和 1 个 footer 页。按当前 1 MiB 的 Blobstore cluster 向上取整，单个 spdk blob 的逻辑范围为 **129 MiB**。预分配在 Create 时占用这 129 个数据 cluster。按初始容量计算，8 TB 除以 129 MiB 的理论上限为 **59,142 个**，实际还要扣除 Blobstore 元数据、运维预留和越过容量阈值写入所需的额外空间。薄分配按已占用的 cluster 计费，空 Chunk 的数量还受目录和 Blobstore 元数据容量约束。[页与 footer 大小](../../include/kyte/protocol/chunk_format.h) · [分配粒度](../../src/chunkserver/spdk_chunk.cc) · [恢复读量实测](spdk-blob-writes.md#128-mib-chunk-的额外恢复扫描)

## 生命周期与健康状态

同一个本机物理实例有两个持久属性。`phase` 依次为 Unsealed、Sealed、Deleted，`health` 可为 Healthy、BrokenReadOnly、BrokenNotAvailable。Deleted 只采用 Healthy 这一种编码。SDK 的 `state` 是这两个属性的投影。健康实例的 `readable_end` 等于已发布 EOF；序号倒退时只收紧可读上界，已封存的 EOF 在本实例整个生命周期内固定。CRC 损坏单页时，其他校验通过的页仍可读。不可用实例和墓碑的可读上界均为零。[共享定义](../../include/kytestore/chunk_state.h)

创建和安装中间态只占一个内存目录名额。正在构建的实例对查询和读请求返回 Busy，成功提交生命周期日志后才进入下表。

| 状态 | 含义 | 允许的业务操作 |
|---|---|---|
| `Writable` | 可以继续追加，当前长度由成功 IO 或恢复观察产生 | Read、Append、Seal、Delete |
| `Sealed` | 已封存，footer 与生命周期记录一致 | Read、Trim、Delete；拒绝 Append |
| `broken_readonly` | 数据页、写序或 footer 异常，启动恢复读重试耗尽，或客户端显式隔离 | 在已知范围内逐页校验读取，也可 GetInfo、Delete、整块替换。确定损坏时允许页修复。 |
| `broken_not_available` | 无可信物理映射或身份，或前台 spdk blob 设备错误 | GetInfo、Delete、整块替换可用，普通数据读写均拒绝。 |
| `Deleted` | 旧对象已逻辑删除，目录保留诊断记录 | 拒绝读写，可重试回收。回收并同步后，允许上层显式 Create 同一 ID |

```text
NotFound --Create--> Writable --Seal / matching SealAt--> Sealed
NotFound --reserve, stage, verify, journal Install--> Sealed
Writable / Sealed --data CRC, page order or footer error--> BrokenReadOnly
Writable / Sealed / BrokenReadOnly --untrusted identity or device failure--> BrokenNotAvailable
BrokenReadOnly --verified page repair--> BrokenReadOnly  (same local UID)
Sealed --authoritative quarantine--> Sealed + BrokenNotAvailable
BrokenReadOnly / BrokenNotAvailable --verified whole replacement--> authoritative phase (new local UID)
Writable / Sealed / either broken state --Delete--> Deleted --reclaim and release--> NotFound
```

- **封存历史**。SDK 先下发已确认的 revision 与最终长度。CS 持久化裁决，核对本地范围，完成 footer 后再持久化 Sealed。
- **损坏与只读**。已知范围内的坏页仍可请求，校验失败返回错误。有效页继续可读。已封存 Chunk 合法 Trim 造成的内部全零页在读取时返回校验错误，保留 Sealed。建议 Append offset 不符只返回 `OffsetMismatch` 和本地 EOF。上层使用这次观察到的 UID、EOF 显式调用 `MarkReadOnly` 时会再次比对，避免隔离已变化的副本。
- **修复与读并发**。修复控制请求仅带逻辑 ID、修复类型和范围。目标在接单时固定本机实例，源在开读时固定本机实例与 EOF。页修复在原实例写入并验证指定范围，状态保持只读。整块修复完整验证新对象、持久化 Replace，再切换目录。已进入的旧读继续用旧对象，最后一个读退出后后台回收。[修复契约](chunk-repair.md)
- **删除与复用**。Deleted 先写 journal，随后回收物理数据，再写墓碑释放记录。释放后 GetInfo、Read、重复 Delete 均返回 `NotFound`。回收已完成且无遗留修复对象时，显式 Create 也可直接使用同一 ID，新实例从空 Writable 开始。上层负责逻辑 ID 复用时取消此前排队的任务。

巡检发现健康 Sealed 副本与权威版本不一致时，可调用内部 `Quarantine`，传入逻辑 revision 和观察到的本机 chunk_journal_sn。两者都匹配时才持久化 Sealed + BrokenNotAvailable，随后可整块替换。过期观察返回 `Conflict`。[隔离接口](chunk-repair.md)

未决 Append 的 WriteRecoveryRequired 与原 EOF 持久化。读者仍可访问已确认前缀。封存裁决与缺尾修复见[单机 API 契约](single-node-api.md)。

## 写入与持久化边界

一个数据页有 4,096 字节，含写序号和 CRC 的页头占 14 字节，每页承载 4,082 字节用户数据。对已写过、空间已分配、句柄热的 spdk blob，末尾追加 4,096 个用户字节通常覆盖两个连续物理页。默认每批最多 64 页，ChunkFS 一次提交 8 KiB。若从某页最后 13 个用户字节之一开始，则覆盖三页，一次提交 12 KiB。CRC 随数据页写入。

以下为 V4 的实测记录。V7 的首次 Append 可直接成批提交，完整布局见[磁盘协议](../publish/chunk-layout.md)。

| 单次请求和实测位置 | ChunkFS 提交的数据 IO | AIO 镜像实际收到 |
|---|---|---|
| Append 到 EOF，尾页命中，位置 4,096 | 一次写 | 写 8 KiB |
| Append 到 EOF，位置 8,179 | 一次写 | 写 12 KiB |
| Append 从 1 MiB cluster 的最后一页写到下一 cluster | 一次写 | 两次 4 KiB 写 |
| 内部 PWrite 到已有数据中间，位置 0，需要保留末页后缀 | 一读一写 | 读 4 KiB，写 8 KiB |
| 内部 PWrite 到已有数据中间，位置 4,096，需要保留两端 | 两读一写 | 各读 4 KiB，再写 8 KiB |
| 首次向已预分配的空 spdk blob Append 8,191 个用户字节 | 首槽使用请求 DMA，后续页一次提交 | 写 4 KiB 数据、一次 fsync、写 8 KiB 数据。[逐笔跟踪](../../tests/experiments/results/2026-11-19-chunk-header.json) |

以上数据写均逐字节回读，生命周期 journal 大小保持不变。薄分配首次占用新区域、spdk blob 扩容、跳过 EOF 补零或更小的批大小也会改变底层 IO 数。本次计数来自实际镜像的 Linux AIO 请求，虚拟设备以下的硬件命令数不在该观测层。[逐笔计数](../../tests/experiments/results/2026-11-19-small-write-io.json) · [可复现实验](../../tests/experiments/small_write_io.py)

- 普通 Append 使用 direct IO 写数据页，完成后发布内存长度并 ACK。重启可能只恢复多页请求的有效前缀。第 0 个物理页一直保留为创建头页，首个用户数据页从物理槽 1 开始。薄分配首次占用新 cluster 时由 Blobstore 建立映射。
- 两种数据后端都将生命周期 journal 写入文件系统元数据目录。每条记录使用 direct IO 并等待 `fdatasync` 成功后才确认。
- Create：物理映射可用后记录 Writable，再对外发布；崩溃遗留的未记录物理对象暂不自动收编。
- Seal 先同步数据与 footer，再同步 Sealed 日志。重启时，目录中已知 Writable Chunk 的有效 footer 可用于补记 Sealed，并拒绝后续 Append。
- Delete：先记录 Deleted，再回收物理对象；即使回收未完成，也不能让旧数据复活。
- MarkBroken：先限制该 Chunk 的新写入，设备不可用时同时限制读取，再记录状态；不把局部数据损坏扩散成其他 Chunk 不可恢复。
- `chunk_meta_checkpoint`：周期性生成，不能迫使每次 Append 等待它。journal 写者固定已同步的截止 chunk_journal_sn 和活动段只读 FD。
  后台合并旧快照及该前缀，每条目录记录携带最后一次生命周期 chunk_journal_sn。Writable 长度在 owner 上按身份补采。独立 head 发布后才可清理前代恢复所需范围之前的文件。

## 重启恢复

1. 加载 `chunk_meta_checkpoint.head` 指定的快照。快照体缺失或损坏时，使用 head 指定的前代。
2. 校验并回放 ChunkOpJournal，按 chunk_journal_sn 合并生命周期变化，形成 Chunk ID、状态与映射的目录。
   重放必须避免旧记录覆盖新状态，尤其不能使 Deleted 复活。日志自身损坏与某个 Chunk 数据损坏分别处理；
   第一版不通过猜测跳过中间日志来获得一个看似完整的目录。
3. 遍历该目录。未知文件/spdk blob 属于 orphan，保留供后续清理，不自动发布。
4. 对 Sealed 和 Writable 均先校验永久头页及其目录身份。Sealed 校验固定 footer 的 ID、unique_id、版本、总长度、seal 时间与 CRC；不默认扫描全部 payload。
   仅 footer 缺失或不匹配时标记 `broken_readonly`，保留 Sealed journal 确认的长度。
5. Writable 检查文件最终页或 spdk blob 专用 footer 槽。有效 footer 的 ID、版本、CRC、长度及物理范围必须吻合，
   空 Chunk 也可据此恢复为 Sealed。仅 footer 损坏时扫描数据页确定可读范围，转为 `broken_readonly`。
   没有 footer 时，复核快照尾页，再顺序检查后续页。每见合法满页继续，合法短页按实际字节结束，首个物理全零页按其逻辑起点结束。边界规则见[快照与恢复扫描](chunk-meta-checkpoint.md#快照长度与恢复扫描)。
6. 找到上述边界，Chunk 继续 Writable，恢复的 EOF 若小于提示值则设置 TailRolledBack。遇到非零坏页则标记 `broken_readonly`，继续确定可读取的本地范围。
7. 完整扫描后，把新发现的 Sealed 和 Broken 写回同一个 ChunkOpJournal 并同步，再接收请求。
   Deleted 重试物理回收。旧数据保持不可访问，只有新的显式 Create 能开放该 ID。

单个 Chunk 的恢复读返回 EIO 或 IO timeout 时最多尝试三次，耗尽后记为 `broken_readonly`，并在
journal 和 `chunk_meta_checkpoint` 保留其 Writable 或 Sealed 来源。健康 Chunk 继续上线。后台每轮复查间隔
5 秒。待复查时，已知范围内的数据通过身份和页校验即可读取。复查通过后提交新的生命周期记录。确定的损坏等待外部修复。
EMFILE、ENOMEM、目录或 journal 故障、截断或 flush 失败仍中止启动并保留原错误。

尾部快速恢复不证明前缀所有页完好，也不能排除“旧短尾页后出现新有效页”等中间断裂。
第一版接受这个边界：读取仍做页 CRC/长度校验。Sealed 的全零内部完整页可能由 Trim 产生，其 CRC 失败只终止
当前 Read，不标记整个 Chunk 为 Broken；非零损坏页、异常尾页仍隔离。全量校验留给可选 scrub。
不为单机恢复加入逐写 WAL、请求去重或强事务提交。恢复可能包含未获客户端 ACK 的数据，
也可能回退不完整的后缀；上层不能据此推导 exactly-once 或请求级原子性。

## 当前实现对应关系

文件和 SPDK 后端共用上述五种状态、`chunk_meta_checkpoint` + journal 恢复入口，以及相同的 footer 校验格式。
文件映射由磁盘身份 + Chunk ID 文件名确定；SPDK 由磁盘身份 + Chunk ID 查询 spdk blob xattr 映射。
当前 KV/`chunk_meta_checkpoint`/journal 没有另存一个可变的 spdk blob ID 字段，xattr 只解析这个稳定的物理定位键，
不增加目录中不存在的 Chunk。Blobstore 中保存磁盘身份的 spdk blob 与 metadata directory 校验同一磁盘身份。

Writable 从快照尾页及其前一页起顺着逻辑页号查找连续数据，遇到首个全零页即停。有效页的写序号下降时，Chunk 转为 `broken_readonly`，可信前缀截止在倒序页的起点。后续读量取决于提示之后的实际数据量和批次预读。Sealed 的 footer CRC 只验证 footer 本身，数据页由各自 CRC 保护，
并不代表已计算和验证整个 Chunk 的 checksum。数据页和 footer 使用 V7。页 CRC32C
绑定格式、Chunk ID、unique_id 和逻辑页号，整页错位不能仅凭原来的有效 CRC 通过校验。14 字节页头记录写序号，序号也参与页 CRC。

`chunk_meta_checkpoint` 体和 journal 均为 V13，独立 head 为 V1。快照和 journal 记录持久化阶段、健康状态、读上界及复查标志。journal 回放逐条校验前序状态和物理实例身份。
从所选快照的截止 chunk_journal_sn 连续回放至日志尾，后缀可以跨多个封闭段和活动段。journal 中的目录释放记录引用该 ID 的原 Delete chunk_journal_sn。
SPDK 的 journal/`chunk_meta_checkpoint` 先复用 filesystem metadata directory，数据页仍走 SPDK。
详细机制与验证边界见 [生命周期恢复实现](lifecycle-recovery.md)。
Blobstore 类型同步升级为 `KyteChunkV7`，映射使用 `kyte.chunk-identity.v1`。旧目录不会自动升级或格式化。

## 业务 API 对应关系

`GetChunkInfo` 提供 observed size、readable_end、capacity、preallocate、生命周期阶段、健康状态、派生的五种状态、seal time、lifecycle chunk_journal_sn 和
本次恢复/尾部回退标记。Broken 和等待回收或释放的 Deleted 可查询。Deleted 记录释放后，GetChunkInfo、Read 和再次 Delete 均返回 NotFound，同一 ID 可以重新 Create。
Append 必填 expect_offset。位置不符的回执供上层对账，可显式标记该实例只读。
没有引入多进程写 lease、逐写 WAL 或 ACK ledger。
完整错误与并发约定见 [单机 API](single-node-api.md)。

## Trim 与句柄回收（2026-11-17）

不维护 Trim 位图或区间元数据。应用负责记录废弃范围；读取废弃范围允许零数据或 `CrcFailed`，
不能依靠 Read 判断该范围是否曾被 Trim。文件后端 punch-hole 与 SPDK write-zeroes 均保留原始零页，
读取返回 CRC 错误，不把整个 Chunk 隔离。文件系统 hole 也可能来自异常 extent 丢失，不能为其合成有效 CRC。
SPDK 不使用读值不确定的 UNMAP 来保证该契约。Trim 不改变长度、不释放预分配 spdk blob 的 cluster，
完整物理容量在 Delete 时回收。异常停机后仍按 best-effort 恢复，不承诺 Trim 的事务原子性。

两后端共用 pin + 有界空闲 LRU。`max-open-handles` 默认 256，IO、DMA 等待和生命周期操作持有 pin，
淘汰只关闭无 pin 的句柄。缓存满且全部被使用时返回 Busy，禁止隐式突破上限。
目录状态决定用户访问权限；ChunkFS 的冷打开是物理访问能力，不承担目录授权。
文件恢复逐个检查后关闭 FD；SPDK 枚举只保留 compact locator，服务时按需打开 spdk blob。
两种后端在启动时识别仍有物理对象的 Deleted 记录，开放服务后由 owner 协程重试回收。回收前同 ID 的 Create 返回 Busy。未知孤儿保留供后续治理。

具体进展、代价和下一阶段见 [规模加固计划](chunk-scale-hardening.md)。

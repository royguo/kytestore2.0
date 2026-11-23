# spdk blob 的尾页写入与首写成本

下文记录 V4 的首写与恢复实验。当前实现使用[永久 4 KiB 头页与 V7 数据布局](../publish/chunk-layout.md)。

## 尾页与向量写

Chunk 数据页占 4096 字节，前 4 字节为 CRC32C，随后 2 字节为有效长度，用户 payload 最多 4090 字节。RPC 用 `recv` 的 iovec 视图把新 payload 直接收到请求的 DMA 页。Append 和写到 EOF 的 PWrite 在缓存命中时引用已提交的旧尾页，将有效前缀复制到第一张请求页，更新有效长度、零填充和 CRC，按连续 DMA 页批量提交。并发读共享旧版本，写完成后才发布新长度和新尾页。[RPC 接收](../../src/transport/photon_chunk_server.cc) · [尾页与 Append 实现](../../src/chunkserver/local_chunk.cc) · [页格式](../../include/kyte/protocol/chunk_format.h)

连续两次各 Append 4096 字节，第二次开始时旧尾页仅有 6 个有效 payload 字节。`page_copy_bytes` 从 8198 降至 6。新尾页的 6 字节页头和 12 字节 payload 单独计入 `tail_cache_fill_bytes`，本笔为 18 字节。两版均只触发一次 8192 字节的镜像写。最靠近页末的测试中，4089 字节的有效前缀仍需复制，随后一次写出 12 KiB。[改造前后的逐笔计数](../../tests/experiments/results/2026-11-19-tail-cache.json)

spdk blob 的向量接口 `spdk_blob_io_writev` 按内存片段顺序写入对象内连续的 IO unit，由 Blobstore 映射到底层设备。AIO bdev 在 Linux 上最终提交 `IOCB_CMD_PWRITEV`。对子页切片，即使总长凑成 4096 字节，位于 DMA 页内偏移 6 的旧 payload 仍不满足当前 AIO bdev 的缓冲对齐要求。SPDK 会取得对齐缓冲并复制。CRC 可以按格式版本、Chunk ID、页号、有效长度、各段 payload 和零填充依次增量计算。修改有效长度后，旧页头的 CRC 也需要更新。[SPDK v25.09 向量写接口](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/include/spdk/blob.h#L996-L1011) · [bdev 对齐检查](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/lib/bdev/bdev.c#L1969-L1988)

下表来自三轮独立的 `/data00` SPDK AIO 实测。在测试程序内比较传给 spdk blob 的每个 iovec 和实际送到内核 `io_submit` 的地址、长度，每轮均回读并验证全部字节和页 CRC。前两行的输入来自相互独立的 DMA 缓冲。

| 提交给 spdk blob 的片段 | 实际 AIO 写 | 内核沿用的原始地址 |
|---|---|---|
| 6 字节页头、2048 字节旧前缀、2042 字节新数据 | 1 次，1 段，共 4096 字节 | 0 / 3 |
| 同样的 3 段再加 1 张完整对齐页 | 1 次，1 段，共 8192 字节 | 0 / 4 |
| 2 张独立的完整对齐页 | 1 次，2 段，共 8192 字节 | 2 / 2 |

已提交尾页按单页持有。旧页由最后一个引用释放，在 LRU 淘汰后仍计入 `tail-cache-mib` 的额度。没有其他使用者时，直接在原槽位填入新页头和有效数据，若尾页变短则清零原有有效后缀。若读者仍持有旧版本，缓存可以在额度内另存新版本。全部槽位都被持有时暂时跳过新缓存填充，后续从盘读取。缓存关闭时，写请求仍可发布其协程内的旧页，可能比写请求活得更久的读者取得私有快照。提交失败时仍保留已发布前缀的 CRC。尾页读在首段 IO 前取快照，请求持有的 DMA 和提交回调留在原 Photon owner 上。[尾页生命周期](../../src/chunkserver/local_chunk.cc) · [DMA 额度](dma-zero-copy.md)

当前边界页和后续整页已处于请求的 DMA 批次中，磁盘沿用同一批页。对非连续的独立整页，上述探针验证了 `spdk_blob_io_writev` 可原样提交其地址。[向量写探针](../../tests/experiments/spdk_tail_writev_probe.cc)

### 端到端性能

在同一台机器交替运行改造前后的 Release。四个 SDK 调用线程通过四条本地 TCP 连接各自写一个 Chunk，随后按返回位置回读，逐字节核对。每组交替六轮，下表列出各轮分位数的中位数。两版的九个逐笔跟踪场景具有完全相同的镜像 IO 序列。[压测程序](../../tests/benchmarks/chunkserver_bench.cc) · [逐轮延迟、吞吐与 CPU 数据](../../tests/experiments/results/2026-11-19-tail-cache.json)

| Append 负载 | 每轮 RPC | P50 改造前 → 后 | P99 改造前 → 后 |
|---|---:|---:|---:|
| 4 KiB，关闭分层计时 | 2,048 | 0.684 → 0.820 ms | 1.372 → 1.505 ms |
| 4 KiB，关闭分层计时 | 8,192 | 0.789 → 0.701 ms | 1.536 → 1.362 ms |
| 4 KiB，每笔分层计时 | 8,192 | 0.758 → 0.762 ms | 1.454 → 1.516 ms |
| 1 MiB，关闭分层计时 | 512 | 22.370 → 22.366 ms | 25.006 → 25.093 ms |

4 KiB 的短测和长测方向相反，端到端收益尚未稳定复现。对每笔计时的长测，按每轮阶段累计时间除以同轮 Append 数再取六轮中位数，尾页获取从 0.133 降至 0.079 µs，SPDK 提交到回调从 330.7 增至 339.0 µs。尾页复制造成的 CPU 工作已减少，整条链路的时延仍主要花在设备完成和 RPC 等待上。[分层计时与计数](../../tests/experiments/results/2026-11-19-tail-cache.json)

## V4 实验中的 Create 写入与恢复

Create 先持久化物理身份，再同步一条长度为 0 的 Writable journal，最后发布内存目录。`KYTECH01` 记录 48 字节，包括 CRC32C、格式标识、Chunk ID、创建代号、逻辑容量和预分配策略。创建代号取物理创建前已持久化的 journal chunk_journal_sn。不同 ID 可以共享同一代号。同一 ID 的删除和再次创建之间至少有一条 Delete，所以两次已发布的创建可以区分。journal v8 和 `chunk_meta_checkpoint` v7 均保存该代号。[header 协议](../../include/kyte/protocol/chunk_header.h) · [元数据协议](../../include/kyte/protocol/metadata_format.h)

| 路径 | Create 在哪里写 header | 重启判空 | 第一次写数据 |
|---|---|---|---|
| 预分配 spdk blob | 原生映射携带身份，物理数据槽 0 写入相同的 EMPTY 记录，4 KiB 页尾全零 | 目录长度为 0、映射允许判空时，只读槽 0 并校验身份、代号、容量、CRC 和填充 | 直接用请求的 DMA 页覆盖槽 0，完成一次设备 flush 后才提交其余页。正常首写省掉一次映射重写。 |
| 薄分配 spdk blob | header 内联于映射，空对象占用零个数据 cluster | 校验映射后查原生分配表，无已分配 cluster 时读取零个数据页 | 首次占用 cluster 时由 SPDK 持久化分配映射。KyteStore 对这条路径不增加首写 flush。 |
| 文件 | O_DIRECT 在槽 0 写入 EMPTY，持久化文件和目录 | 用文件实际长度定位末页。空文件应为一个匹配的 EMPTY 页，缺失 header 的零字节 inode 会隔离为 Broken | 正常数据覆盖槽 0，文件末端界定恢复扫描范围。空 Seal 用 footer 覆盖槽 0。 |

用户逻辑偏移 0 和每页 4,090 字节 payload 的映射继续沿用。预分配对象首次直接写其他槽（包括空 Seal 写固定 footer）时，先同步原生映射中撤销 EMPTY 快速判空的标志，才提交该写。重启可发现已落盘但尚未写 Seal journal 的 footer。薄分配在分配 cluster 后、数据写完成前退出时，恢复扫描已分配范围。全部为零且原生 header 有效时可以恢复空对象。[spdk blob 实现](../../src/chunkserver/spdk_chunk.cc) · [现行文件后端](../../src/chunkserver/file_chunk_fs.cc) · [SPDK 分配语义](https://spdk.io/doc/blob.html)

在 `/data00` 独立 AIO 镜像上，分别跟踪三笔 128 MiB Create 的 RPC 往返。每笔预分配 Create 依次产生镜像映射写、打开时的映射读、独立 header 页写、镜像 fsync、journal 写和 journal fdatasync。薄分配省去独立 header 页写。写请求均为 4 KiB。两笔应用持久化操作分别对应预分配 **3 笔写**、薄分配 **2 笔写**，镜像只 flush 一次。不同碎片程度或设备可能产生不同的底层请求数。对同样的 8,191 字节首笔 Append，预分配实测写 4 KiB、flush、写 8 KiB，随后一次 200 字节追加只写 4 KiB。[逐笔 AIO 跟踪与强杀恢复验证](../../tests/experiments/results/2026-11-19-chunk-header.json)

按 8 TB SSD、128 MiB 预分配 Chunk、1 MiB cluster 的上限估算，59,142 个**健康空 Writable** 判空共读 231.02 MiB 数据页。若需要保守扫描，10,000 个预留 129 MiB 的对象可产生约 1.23 TiB 读量。两项均不含 Blobstore 枚举、打开和目录回放。非空对象的 EOF 搜索策略见[快照位置与恢复边界](chunk-meta-checkpoint.md#快照长度与恢复扫描)。

## 首次写入与恢复

以下为 Blobstore type `KyteChunkV3` 时的对照记录。本节的“现行”和“候选”均指实验当时的状态。当前实现和实测结果见上面的 Create 一节。


Create 在 spdk blob 的 `kyte.mapping.v2` 属性中保存带 CRC 的 Chunk ID 和 `never_written=true`。恢复时，只有目录为 Writable、记录长度为零、映射可信、几何尺寸与配置一致，才可以据此跳过打开和数据页扫描。首次物理写先将标记改为 false，等待 `spdk_blob_sync_md` 和设备 flush 完成，再提交数据。如果在标记落盘与数据写入之间中断，重启会扫描一个可能仍为空的对象。如果将清标记延后到数据写入之后，重启可能仍信任旧标记，把已有数据当作空 Chunk。普通写入按 direct IO 完成确认，每个对象只承担一次清标记屏障，普通 Append 不增加生命周期 journal 记录。[spdk blob 实现](../../src/chunkserver/spdk_chunk.cc) · [映射属性](../../include/kyte/protocol/spdk_mapping.h)

在新建的 64 KiB 容量 Chunk 上追加 4 KiB，数据页共写 8 KiB。预分配时，第一次在镜像上观察到 4 KiB 元数据写、一次 fsync 和 8 KiB 数据写。薄分配还多一次 4 KiB 写，用于首次分配 cluster。第二次两种模式都只有 8 KiB 数据写。改变 `chunk_meta_checkpoint` 的周期不会消除首写屏障。后续写入进入一个尚未分配的薄 cluster，或扩大 spdk blob 几何尺寸时，还可能产生相应的元数据操作。[两种策略的实际 IO 序列](../../tests/experiments/results/2026-11-19-spdk-blob-writes.json)

### 小对象的延迟和启动代价

实验版本为初始占一个逻辑 cluster 的新 spdk blob 在创建时将内存和持久化标记都置为 false。这样可以省去首写清标记，启动按既有保守恢复流程检查。对照版本运行现行策略。生产默认仍采用现行策略。

本机 `/data00` 为客体可见 virtio 设备上的 ext4。使用 Release、SPDK AIO、1 MiB cluster、热句柄、单连接 TCP、QD1，每个写入的对象依次追加八笔 4 KiB。每轮另留 96 个空对象。下表取四轮各自统计值的中位数，每组共 384 次首写及 2688 次后续写。每轮完成写入后强杀、重启并校验全部 192 个 ID、容量、状态、长度和所有已写字节。启动耗时含监听就绪探测。[逐轮结果与二进制指纹](../../tests/experiments/results/2026-11-19-spdk-blob-writes.json)

| 物理分配与策略 | 首写 P50 / P95 | 后续写 P50 | 每轮恢复读取页数 | 启动至就绪 |
|---|---:|---:|---:|---:|
| 薄分配，现行 | 1.987 / 2.788 ms | 0.503 ms | 24,576 | 527 ms |
| 薄分配，创建即允许扫描 | 0.871 / 1.326 ms | 0.495 ms | 24,576 | 514 ms |
| 预分配，现行 | 1.781 / 2.442 ms | 0.599 ms | 24,576 | 518 ms |
| 预分配，创建即允许扫描 | 0.557 / 0.920 ms | 0.563 ms | 49,152 | 1,001 ms |

小对象场景的关键变量是每秒首次写入的对象数。对同一个 spdk blob 持续写入，固定成本可以由其生命周期内的多次写分摊。对大量只写一两次的对象，首写延迟会直接反映到业务。未写入的薄 spdk blob 仍需打开检查，原生分配表可跳过无分配区间，本实验的 96 个空对象没有增加数据页读取。对预分配且可能长期为空的对象，即使逻辑容量仅 64 KiB，每个空对象保守恢复也会多扫一个 1 MiB cluster，本次合计多读 96 MiB。原生分配状态可用于界定扫描范围，数据有效性仍由页 CRC、地址及内容决定。[SPDK 分配查询](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/include/spdk/blob.h#L508-L532) · [恢复实现](../../src/chunkserver/spdk_chunk.cc)

### 所有新 spdk blob 的首写评估

若可承担启动扫描成本，建议把“创建时进入保守恢复”应用到所有新 spdk blob。新对象在 Create 本来就要同步的映射属性和内存 locator 中均使用 `never_written=false`。此后首笔 Append/PWrite 直接进入原有数据链路。这一调整只涉及新对象的初始标记，沿用现有生命周期 journal。生产端目前使用首写屏障，本节评估使用单独构建的实验二进制。

| 场景 | 评估方案下仍需完成的操作 |
|---|---|
| 已预分配，写入在现有几何范围内 | 仅数据页写入。本次从偏移零开始的 4 KiB 用户首写，对应一次 8 KiB 数据写。 |
| 薄分配，首次触及一个新 cluster | Blobstore 分配并记录物理映射，再完成数据写入。4 KiB 首写实测仍有一笔 4 KiB 元数据写，镜像没有收到首写标记的 fsync。 |
| 跨出当前 spdk blob 几何范围、Seal、Delete | 扩容、封存和删除各自的持久化顺序仍需执行。 |
| 异常重启 | Writable 的观察长度由地址绑定的页 CRC、有效长度、padding 和 footer 确定。薄分配用原生分配表定位扫描上界。厚分配通常需要扫描未用的预留尾部，空对象可能读完整个预留区。 |

以默认的 8 MiB 物理预留复测。每轮保留 32 个空对象，另给 32 个对象各追加八次 4 KiB。四轮交替对照，每次强杀后校验所有 Chunk 的状态、长度与数据，再删除一个已写对象、用同 ID 重建空对象，第二次强杀重启验证。两种分配方式、两种策略合计通过 32 次强杀恢复。另做四组首笔 PWrite 专项，向另一空对象偏移 8197 处写入 4096 字节。八次强杀恢复后，确认重建对象仍为空，并逐字节核对另一个对象的零填充间隙和 payload。专项用时单列于原始结果。[逐轮记录、实验补丁与二进制指纹](../../tests/experiments/results/2026-11-19-tail-cache.json)

| 默认容量下的对照 | 首写 P50 现行 → 创建即允许扫描 | 每轮恢复读取 | 重启到可服务 |
|---|---:|---:|---:|
| 薄分配 | 1.902 → 0.990 ms | 32 → 32 MiB | 387 → 419 ms |
| 预分配 | 1.506 → 0.562 ms | 256 → 512 MiB | 1.404 → 2.799 s |

CRC 包含 Chunk ID 和页号，显式删除后重用同一 ID 还依赖物理回收的清零契约。实验专门覆盖已写对象删除、同 ID 空对象重建、强杀再恢复并验证 `ReadPastEnd`。普通数据写的确认仍是 direct IO 完成，整机掉电持久性需在目标设备单独验证。[容量与清零策略](phase2-spdk.md)

### 128 MiB Chunk 的额外恢复扫描

假设最近的 `chunk_meta_checkpoint` 看到长度为 0。随后有两种可能，对象一直为空，或一次 Append 已成功、进程在下次快照前退出。两者的 `chunk_op_journal` 都只有 Create。现行首写在提交数据前持久化清除 `never_written`，因此恢复时若标记仍为真，就有依据直接发布空对象。取消首写同步的实验策略在 Create 时直接标记为“可能写过”。恢复必须通过原生分配表或盘上的有效页确定 Writable 的 EOF。扫描从可能存在数据的最靠后位置开始，向前找到首个有效页即可确定长度。一个零页只能说明这一页的内容，内部 Trim 或受损页都可能出现在有效数据之前。[首写顺序和逆向恢复](../../src/chunkserver/spdk_chunk.cc)

| 单个 128 MiB 逻辑 Chunk | 预分配 | 薄分配 |
|---|---|---|
| Create 后 | 129 个 1 MiB 物理 cluster 已归该对象所有，EOF 为 0。 | 建立同样的逻辑地址范围，初始占用 0 个数据 cluster，EOF 为 0。首次写到新 cluster 时再分配并记录映射。 |
| 从未写入，取消标记后的数据页读量 | 分配表只能说明空间已预留。恢复需从末尾扫到开头确认全零，额外读 129 MiB。 | 分配表显示没有任何数据 cluster，数据页读取为 0。仍有对象打开和元数据检查开销。 |
| 只在开头写过 32 KiB | 从预留区末端回扫，实测读 129 MiB。原策略也需要这次扫描。 | 跳过末尾 128 个未分配的 cluster，从首个已分配 cluster 末端回扫，实测读 1 MiB。原策略也需要这次扫描。 |

在 `/data00` SPDK AIO 上用一个空对象和一个仅写入 32 KiB 的对象复核。现行与取消首写同步两版的恢复读取总量，预分配分别为 129 和 258 MiB，薄分配都是 1 MiB。四组共八次进程强杀恢复均通过。计数来自 Chunk 恢复读页，Blobstore 元数据 IO 另计。[实测数据与命令](../../tests/experiments/results/2026-11-19-128mib-recovery.json) · [SPDK 分配语义](https://spdk.io/doc/blob.html)

按 8 TB 单盘估算，额外读量取决于原本能凭空对象标记跳过的 Writable 数量。每 10,000 个这样的预分配对象会多读约 **1.23 TiB**。若这些对象采用薄分配，新增的数据页读取为 **0**。已经写过的 Writable 原本就要定位尾页，正常 Sealed 只校验 footer。[单盘估算基线](chunk-model.md#单盘估算基线)

### 用首个数据页判空的设计评估

Create 的 journal 已记录零长度。周期性 `chunk_meta_checkpoint` 中的长度是采样时的 EOF。考虑快照后成功追加 32 KiB 的预分配对象，它和一直为空的对象都可以有正确的固定身份头、长度为 0 的目录记录和全零的物理末页。身份头能校验映射。要从一页判断为空，还需要该页包含只在本次创建且仍为空时才可能存在的证据。当前的持久化 `never_written` 已提供这种证据，代价是首写屏障。下列改动为候选方案。[快照长度的采样规则](chunk-meta-checkpoint.md) · [现行恢复顺序](../../src/chunkserver/spdk_chunk.cc)

| 判空策略 | 每个健康空预分配对象的数据页读取 | 10,000 个 | 59,142 个 |
|---|---:|---:|---:|
| 现行，可信 `never_written` | 0 | 0 | 0 |
| 去掉证明，实验对照的反向扫描 | 129 MiB | 1.23 TiB | 约 7.28 TiB |
| 候选，校验固定位置的空记录 | 4 KiB | 39.06 MiB | 231.02 MiB |
| 候选，另读固定 footer 排除未记入 journal 的 Seal | 8 KiB | 78.13 MiB | 462.05 MiB |

表中只计 Chunk 页，目录回放和 Blobstore 元数据另计。候选行假设下述身份、写入顺序和封存条件成立，未计异常回退。

**预分配。** 可在创建时把带类型、格式版本、Chunk ID、创建代号和 CRC 的 `EMPTY` 记录写入第 0 个数据槽。创建代号在物理创建前确定，同时写入 Create 记录，以区分同 ID 的不同生命周期。首个非空 Append 直接用正常数据页覆盖它。首次 PWrite 跳过 EOF 时也从第 0 页开始写入带 CRC 的间隙页。Trim 可以把首个历史页清零，但只有 Create 可以生成有效的 `EMPTY`。恢复只在目录长度为 0、身份和创建代号一致、封存与写入顺序均允许时发布空对象。全零、校验失败或与正长度快照矛盾时走保守恢复。确认读到其他身份的记录时隔离该映射，拒绝对外提供数据。[跨 EOF 写入](../../src/chunkserver/local_chunk.cc) · [Trim 契约](trim-discard.md)

**封存和写入顺序。** 空 Chunk 也能 Seal。当前先同步物理 footer，再写 Seal journal，二者之间退出时，目录仍会显示 Writable。第一版可先读固定 footer，再用首个数据槽判空。若要把这条路径收敛为一页，空 Seal 应在同一槽留下可恢复的封存记录，或在 footer 可见前持久撤销 `EMPTY`。对首次多页写，direct IO 和页 CRC 本身无法排除掉电后“旧的有效 `EMPTY` 加已写入的后续页”。若要求这种情况下也能信任一页判空，需先使首个数据页的更新持久，再允许后续页落盘。无法建立这种顺序时，保留现有持久标记或使用保守扫描。首写是否能省去单独的 flush 取决于后端提供的保证。[空 Chunk 封存恢复用例](../../tests/chaos/aio.py) · [页格式](../../include/kyte/protocol/chunk_format.h)

**薄分配。** 保留 Chunk ID 在 spdk blob 映射属性中，利用原生分配表判空。没有分配数据 cluster 时，数据页读取为 0。若为了放置同样的 4 KiB 头而写入第 0 页，每个新建空对象都会立即占用一个 1 MiB cluster。[SPDK 分配语义](https://spdk.io/doc/blob.html)

**非空 Writable（当时的候选方案）。** 后续落地规则见[快照与恢复扫描](chunk-meta-checkpoint.md#快照长度与恢复扫描)。若要缩小正常非空对象的扫描范围，可进一步验证从快照 EOF 查找随写入移动的结束标记。所有推进 EOF 的 Append 和 PWrite 都必须消费旧标记，覆盖写和 Trim 要保持当前边界。EOF 恰在 4090 字节 payload 边界时，需为下一槽的结束标记留位置，单独核算额外页写和与 footer 共用边界的处理。快照后有增长时仍需追到新末尾，遇到 Trim、损坏或写入顺序不确定则回退。要把任意非空对象的恢复也限制在固定页数，需要额外的持久化尾部位置或等价证明。

**Create 的 IO 数。** 物理对象和身份信息须先持久化，然后发布 Create journal。三个独立的 128 MiB Create 请求在现行 `/data00` SPDK AIO 上均观测到镜像写 4 KiB、读 4 KiB、两次 AIO fsync，以及 journal 写 4 KiB 和一次 fdatasync。`PhotonSpdkChunkFS::Create` 和 `SyncCreated` 当前各发一次 flush。如果引入首个数据槽的空记录，建议在现有物理创建阶段写入它，再验证一次屏障能覆盖映射和数据槽，之后发布 journal。两次逻辑提交的设备请求数需实际跟踪。[本次 Create 跟踪及恢复反例](../../tests/experiments/results/2026-11-19-128mib-recovery.json)

本次另在同一生产格式上向偏移 12,287 写入 64 字节，并 Trim 开头两个完整 payload 页。没有新快照，数据写和 Trim 期间 journal 大小不变。强杀重启后 EOF 为 12,351，首字节读返回 `CrcFailed`，末尾 64 字节逐字节一致。首部遇到无效数据页时仍需寻找后面的有效数据。[实验记录](../../tests/experiments/results/2026-11-19-128mib-recovery.json)

### 复现

`RELEASE` 指已配置 Photon、SPDK 和依赖的 Release 构建目录，`SCRATCH` 指 `/data00` 中新建的实验目录。以下 CPU 编号对应本次机器，服务与压测客户端使用互不重叠的 CPU。

```sh
python3 tests/experiments/build_io_variant.py --reference-build "$RELEASE" --output "$SCRATCH/control" --target kytestore_chunkserver
python3 tests/experiments/build_io_variant.py --reference-build "$RELEASE" --output "$SCRATCH/scan" --target kytestore_chunkserver --scan-small-spdk-blobs
taskset -c 16-19 python3 tests/experiments/first_append.py --control "$SCRATCH/control/build/kytestore_chunkserver" --scan "$SCRATCH/scan/build/kytestore_chunkserver" --data-dir "$SCRATCH" --output "$SCRATCH/latency" --client-cpus 20 21 22 23
for policy in control scan; do
  taskset -c 16-19 python3 tests/experiments/small_write_io.py --server "$SCRATCH/$policy/build/kytestore_chunkserver" --data-dir "$SCRATCH" --output "$SCRATCH/trace-$policy" --first-appends
done
cmake --build "$RELEASE" --target kyte_spdk_tail_writev_probe
taskset -c 16-19 "$RELEASE/kyte_spdk_tail_writev_probe" "$SCRATCH"
```

评估所有新对象时，将实验构建参数换为 `--scan-all-spdk-blobs`。在 `first_append.py` 中使用 `--capacity 134217728 --objects 1 --rounds 1` 可复现 128 MiB 逻辑容量下的读量对照。早先的 8 MiB 物理预留实验使用 `--capacity 8372230 --objects 32 --rounds 4`。

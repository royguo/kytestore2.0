# 单机内存预算与 OOM 约定

2026-11-17 第一阶段实现，第二阶段补齐启动规划与交叉校验。统一预算用于让受管分配在耗尽时返回明确错误，
不是对整个进程 RSS、页缓存或 cgroup OOM 的证明。

## 分配与计费

| 类别 | 实现与计费 | 释放 |
|---|---|---|
| 普通 C++ 对象、STL、RPC buffer、目录/缓存 | 自有 executable 链接全局 new/delete 包装；默认 jemalloc，可选 system；按 `malloc_usable_size` 的 size class 计费 | delete 同时归还预算；支持对齐、nothrow 和跨线程释放 |
| Photon 协程栈 | 启动前安装成对的 stack alloc/free hook，按完整请求栈空间计费，保留原 guard page | Photon 释放栈时归还；自有 fiber 默认 8 MiB、可由 `fiber-stack-kib` 调整；Photon 内部栈另按其原尺寸计费，不能按已触碰的 RSS 估计并发容量 |
| SPDK / DMA | 初始化前预留 EAL memory、request-dma-mib 和 `batch_pages × io_depth × 4096`；malloc bdev 另预留整个模拟设备 | 关闭完成后释放；关闭失败保留预留及活跃句柄 |
| 外部运行余量 | standalone server 默认预留 64 MiB，可由 `runtime-reserve-mib` 调整，覆盖未逐项计费的 C runtime / OS 辅助栈余量 | 进程退出路径释放 |

所有类别共用一个原子总计数，先通过预算 CAS 再分配，超过上限立即拒绝。
分配器 size class 比请求更大时补计差额；补计失败就释放实际分配并归还原预留。
计数自身不分配、不使用锁或 TLS。快照各分项在并发采样时可能略有时间差。

普通小对象继续使用 `kytestore::memory::New<T>/Delete<T>/MakeUnique<T>` 或标准 new/STL，
复用 jemalloc 的 size class 和 thread cache；没有再建一套逐类型 slab。
SPDK DMA 池保持独立，普通对象不占 DMA 内存。

RPC 读写通过同一 `ChunkBuffer` 借用完整请求页，替代连续 heap payload，按整请求取得额度。
请求 DMA 默认 128 MiB，和实际 IO 深度独立；缓存按需增长、计费上界启动前已预留。
SPDK 启动规划将准入工作区与请求 DMA 容量取较大值，避免把同一份 payload 再规划成 heap buffer。
短期 IO 池独立留出，避免网络持页导致尾页/恢复 IO 无周转内存。详见 [DMA 页直通](dma-zero-copy.md)。

尾页缓存按 4096 字节页向 `tail-cache-mib` 计费，最后一个持有者释放时归还。被 LRU 淘汰但仍由读写请求持有的页包含在 `kytestore_chunkserver_tail_cache_bytes` 中。额度用尽时，写入可正常完成，后续读按需重新取页。关闭缓存时，写协程发布的临时旧页使用已计费的协程栈。缓存索引和引用控制块使用进程堆预算。[尾页所有权](spdk-blob-writes.md#尾页与向量写)

SPDK 外部预留是保守估计，可能与 EAL 已分配内存有重叠；不对其内部每次 malloc
重复精确计费。普通 C malloc、jemalloc retained pages、OS 栈实际增长、内核 socket
内存等也不能由这些计数推导出硬 RSS 上界。部署仍需设置进程/cgroup 硬上限与余量，
当前启动阶段已统一校验各参数关系并检查可见的 cgroup v2 限制，详见
[配置与资源规划](server-configuration.md)。此检查不会设置部署硬限制。

## 启动与观测

`kytestore_chunkserver ... --memory-limit-mib=1024` 为 standalone 入口默认值，
最小 128 MiB，仅启动时设置。完整内存规划放不下时启动失败；默认 256 MiB 准入预算
及其他默认余量不能直接放入 128/256 MiB 总预算。设置低于当前已计费用量会被拒绝；底层预算 API 的
0 表示只计费、不限额，CLI 不提供关闭限额的值。demo/UT/benchmark 不自动套用
standalone 的 1 GiB 默认值（`kyte_chunk_demo serve` 共用 host，采用该默认值）。安装给用户的 `libkytestore_client.so` 不覆盖宿主 new/delete，
也不强制替换宿主分配器或 Photon stack hook。

`GET /stats` 返回 `memory_limit`、`memory_used`、`memory_heap`、`memory_stacks`、
`memory_external`、`memory_peak`（单位均为字节）和 `memory_rejected`（拒绝次数）。
内存上限暂不支持在线修改。

配置层为 runtime/SPDK、控制 fiber、连接栈、元数据子额度、tail cache、准入量和工作余量做规划；
默认最大连接数据此自动缩减，显式连接数超出规划就拒绝。工作余量不是预先扣费的
专属管理池；常驻目录与 SPDK locator 另外受默认 64 MiB 元数据子额度约束，但其他运行时分配仍可能触发 OOM。受管预算+RSS 余量必须
小于等于声明的部署容量和实际可见的有限 cgroup v2 上限。

Client 队列和 Server admission 的 `max_inflight_bytes` 仍是工作量预留：
`8192 + 2 × payload length`。它与活跃分配总预算分工不同，不把同一预留再加入堆用量。
前者返回 Busy/RequestTooLarge，后者通过分配边界返回 OutOfMemory。

## OOM 行为

| 位置 | 语义 |
|---|---|
| 启动/恢复/创建 fiber | 明确失败并回收已创建的资源；不会因为内存不足写入 Broken |
| 接收新连接时无法创建 handler | 关闭该连接、释放注册与 socket；已有连接不因此被全局关闭 |
| Read 分配失败 | 返回 OutOfMemory，清空成功输出语义；释放准入、锁和临时对象，不污染 Chunk 状态 |
| RPC 请求 buffer / handler 异常 | 尽可能以固定消息和栈上 header 返回错误；无法完整回复时关闭连接，修改请求由 Client 判为 OutcomeUnknown |
| 修改已开始后抛分配异常 | 返回 OutOfMemory，并停止该 store 的正常访问；后续 JournalUnavailable，重启恢复确认实际结果；不能据 OOM 推导“没有执行” |
| journal 已提交、目录发布失败 | 使 snapshot 失效，禁止轮转/截断；保留权威 journal 供重启恢复 |
| `chunk_meta_checkpoint` worker 分配失败 | 返回 OutOfMemory，释放临时状态，保留旧 `chunk_meta_checkpoint`/journal；周期任务稀疏记录失败 |

错误回退使用无动态分配的状态值，OOM 的 message 允许为空；业务必须按 code 判断。
受管堆耗尽不等于内核 OOM killer；物理内存枯竭、第三方 C 库内部不可恢复失败以及
卡死设备上的退出上界仍需独立的部署和故障验证。

2026-11-17：文件 FD 与 spdk blob handle 采用默认 256 的有界 pin/LRU 缓存。常驻目录、
locator 和 tombstone 现受共享元数据字节额度与记录上限约束；Create 先准备目录资源，
`chunk_meta_checkpoint` 分批加载，销毁失败候选后才可能回退。新增局部配额错误 MetadataLimitExceeded，
区别于全局 OOM。`chunk_meta_checkpoint` 约 7 MiB 固定缓冲在服务启动前分配并复用，计入普通堆和工作余量。
具体边界见 [元数据容量治理](metadata-capacity.md)。这些措施仍不构成整个进程 RSS 硬限制。

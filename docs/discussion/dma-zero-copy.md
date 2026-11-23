# ChunkServer RPC 与数据页共用缓冲

本轮统一 RPC Append / Read 的页所有权，去掉两次随 payload 大小增长的复制。
RPC 使用整包 CRC32C。V7 数据页使用 14 字节页头和 4082 字节页内 payload。[当前数据页布局](../publish/chunk-layout.md)

## 数据链路

```text
Append: admission → 整请求借页 → recv(iovec payload views) + 请求 CRC
        → CRC 成功 → Chunk 写锁/offset 重验 → 尾页前缀合并/页 CRC → SPDK
Read:   已提交长度/尾页快照 → 整请求借页 → SPDK → 页 CRC
        → 整响应 CRC → send(iovec header + payload views) → 归还页
```

`ChunkBuffer` 集中定义在 `chunk_types.h`，持有 move-only `PageBuffer` 块。
只复制短小的 iovec 描述符，不拼接 payload。首尾视图裁剪任意 offset/length；网络不会发送页头、
旧尾页前缀或页内 padding。SPDK 按既定 batch_pages 从同一批 DMA 页提交 IO，不经过 staging。
文件后端使用同一接口、按进程预算分配对齐页，RPC 同样省去整块输入/输出复制。

网络每批最多 64 个 payload 片段；处理短读/短写、截止时间和协作调度。
直接使用 Photon 的向量 recv/send，借用栈上的描述符，省去 readv/writev 包装层在超过
8 个片段时的额外堆分配与描述符复制；部分传输由统一 PhotonWireIO 循环推进。
整包 CRC 按网络逻辑字节顺序增量计算，直接遍历视图，无须 flatten。
页 CRC 覆盖 format 4、Chunk ID、逻辑页号、valid length、payload 和 padding，尾页 padding 写零；
身份前缀仅为 24 字节栈数据，不复制 payload；页编码按 IO 批次执行，避免大文件 IO
在开始提交前连续占用 owner 做整包页编码。DMA 新块无需先全量清零。

## 状态与生命周期

- Append 接收期间不持 Chunk 写锁。请求 CRC 通过后才取锁，重新验证 Writable、offset、容量；
  CRC 错误和不完整接收不会触发数据写入。首次写标记与原有失败隔离规则保持一致。
- 非整页追加保留旧尾页快照，供并发 reader 访问；只把旧有效前缀复制进新首个 DMA 页。
  末尾缓存仍受上界约束，不为每个 Chunk 常驻分配 DMA 页。
- Read 在任何历史页 IO 等待之前取得已提交尾页快照；结果页独立于之后的 Append/Delete/缓存淘汰。
  所有页验证、整响应 CRC 完成后才发送成功响应头，后段 CRC 错误不会泄露一个部分成功结果。
- 页借用必须在后端关闭前、原 owner 上释放。写页保留到 SPDK 实际完成；读页保留到普通 TCP
  send 消费完对应缓冲。网络断开不会取消已经提交的设备 IO，也不会提前释放回调引用的内存。
- 配额失败、分配中途失败、CRC 失败、收发超时、连接断开和 Stop 均由 RAII 归还借用及准入额度。
  后端 Close 在仍有请求借用或 IO 时返回 Conflict。

## 两种资源额度

| 额度 | 默认 | 含义 |
|---|---:|---|
| `request-dma-mib` / `KYTE_REQUEST_DMA_MIB` | 128 MiB | 网络和业务处理期间持有的请求页；按 batch_pages 块取整 |
| `io-depth` | 32 | 实际数据 IO 的并发提交数，独立 semaphore 控制 |
| 短期 IO DMA 池 | batch_pages × io-depth × 4096 | 标量/非 DMA 调用、恢复、尾页读取等的周转缓冲 |

请求池启动时预热一笔最大合法 IO 与 io-depth 两者需要的较大块数，并触碰这些页，
把首笔大 IO 的缺页成本移到服务就绪前；不超过请求池容量，其余按需增长并复用。
这是每 owner 的固定缓存，不按 Chunk 数增加；代价是启动时间和最低驻留内存。
`no-dma-cache` 同时关闭两池缓存及预热。
128 MiB 是容量上界，不是为每个请求分配 128 MiB。请求长度为零不借页。
借页前检查整请求额度，不在占有部分请求页时等待另一部分：暂时耗尽返回 Busy，
单请求超过池总容量返回 RequestTooLarge。分配失败返回 OutOfMemory，已经取出的部分借用全部回滚。
这些错误不会把健康 Chunk 标记为 Broken。

配置校验要求请求池能够容纳一笔当前 Chunk 容量和 64 MiB hard limit 允许的最大 IO，
包括非对齐首尾页和 DMA 块取整。对于默认 64 页/块，最大 64 MiB payload 需要略大于 64 MiB 的
物理缓冲，不能把池简单配置为 64 MiB。batch_pages 或 Chunk 容量改变时重新计算。
按默认 64 页/块计算，一笔 64 MiB 请求占用 64.25 MiB，因此 128 MiB 池不能同时持有两笔这种请求；
第二笔会返回 Busy。并发容量应按物理块占用规划，而非只除以逻辑 payload 大小。
设备 EAL 空间仍需容纳设备模拟内存、SPDK 内部资源和 DMA 页，实际分配失败不会越过错误边界。

请求池容量在 SPDK 初始化前加入进程 External 预留；每次借还不重复计费。
启动规划把 SPDK 的请求工作区按 `max(admission.max_inflight_bytes, request_dma_bytes)` 计算，
因为 DMA 页已经替代原来的 heap payload 缓冲；短小描述符和错误消息由工作余量覆盖。
文件后端仍按原有准入工作区规划。SPDK/EAL 预留保持保守估算，不等价于整个进程 RSS/cgroup 限制。

新增监控：request DMA 活跃字节、历史峰值、容量、缓存驻留字节、容量拒绝计数，以及
`io_wait` 的队列深度、字节、峰值和最老等待时间；标准 OpenMetrics/Remote Write 和聚合日志均导出。
原 `dma_wait` 表示短期周转池等待，`io_pending` 表示已提交的数据 IO。

## 免复制的边界

- 主 RPC 路径不再使用整块输入 char[] 或 Read 响应 string。
- 缓存命中的已提交尾页由写协程和读者共享。旧前缀合入请求 DMA 页，缓存填充只复制页头和新尾页的有效字节。读响应接管快照时复制到自己的回复页。
- 小段向量写的 AIO 实测显示，拆分 6 字节页头、旧前缀和新增 payload 会使 SPDK 将整批复制到对齐缓冲。独立、整页对齐的两个 DMA 段可直接到达内核。[尾页所有权和缓冲地址实测](spdk-blob-writes.md#尾页与向量写)
- LocalChunkStore 的 string/string_view 便利重载需要在连续数据与页之间复制；RPC 使用页重载。
- SDK ReadInto 直接接收最终输出；保留“失败不修改目标缓冲”语义的 C read 接口仍有其必要复制。
- CRC 仍需要扫描字节。普通 TCP 内核复制以及 malloc bdev 的模拟设备复制未消除。
  `page_copy_bytes`、`staging_copy_bytes` 和 `tail_cache_fill_bytes` 分别统计应用层页复制、暂存复制和尾页缓存填充。

若大 IO 并发的 DMA 驻留后续成为瓶颈，再评估分帧响应与最终 CRC/status 的流式 Read；
当前不改变整包请求 CRC 必须在写入前验证的语义。

实现验证与性能数据见 [DMA 对照实验](../../tests/benchmarks/results/2026-11-18-dma/README.md)
和 [回归记录](../../tests/ut/results/2026-11-18-dma/README.md)。

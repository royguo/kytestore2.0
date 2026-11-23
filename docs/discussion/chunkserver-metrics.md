# ChunkServer 指标、周期汇总日志与标准上报

2026-11-17：实现 ChunkServer 侧第一版。AdminServer 独立服务及其转发、页面、配置存储
留待后续；当前可以直接连接用户的 Prometheus Remote Write 接收端。

## 使用

不配置远程地址时，默认每 **30 秒**生成快照并打印一组 INFO 汇总日志，同时提供本地
`GET /metrics`。配置远程地址后，同一份快照再通过标准 Remote Write 上报。
启动时会先发布一份初始快照，用于抓取和累计量基线；周期汇总日志从第一个完整周期开始。

```sh
kytestore_chunkserver /data/kyte 17000 --admin-port=17001 \
  --metrics-interval-seconds=30 \
  --metrics-cluster=production --metrics-node=chunkserver-01 \
  --metrics-remote-write-url=http://127.0.0.1:9090/api/v1/write

curl --fail http://127.0.0.1:17001/metrics
curl --fail -X PUT http://127.0.0.1:17001/config \
  --data 'metrics_interval_seconds=10'
```

自建 Prometheus 需启用 `--web.enable-remote-write-receiver`。远程目标可以是未来
AdminServer 暴露的标准入口，或用户配置的任意完整接收 URL。第一版只有一个主动上报目标。

| 配置 | 默认值 | 说明 |
|---|---|---|
| `metrics-sample-every` | 64 | 0 关闭分层计时，1 全量，N 按请求以 1/N 概率采样。范围 0–1000000，可在线调整。 |
| `metrics-interval-seconds` | 30 | 1–86400 秒；CLI、环境与在线修改共用校验 |
| `metrics-remote-write-url` | 空 | 空表示只输出本地日志和抓取快照；要求完整 HTTP/HTTPS 接收路径 |
| `metrics-cluster` | `default` | 标签 `cluster` |
| `metrics-node` | 当前主机名 | 标签 `instance`。同一集群应显式指定能区分上报实例的稳定名称。 |
| `metrics-timeout-ms` | 2000 | 单次上报网络请求超时，1–5000 毫秒，可在线调整。 |
| `metrics-bearer-token-file` | 空 | 读取 Bearer token；不将 token 放入 URL 或有效配置输出 |
| `metrics-ca-file` | 系统信任库 | 可指定 HTTPS CA 文件，始终启用证书与主机名验证 |

例如 `KYTE_METRICS_INTERVAL_SECONDS=10`；优先级仍为 CLI > 环境 > 默认。
周期、分层计时采样率和上报超时均可在线修改。调整周期会从修改时刻开始计时，采样和超时分别用于后续请求和传输。重启后恢复启动配置。
与准入字段混合修改时先完整校验，失败不改变任何字段；只改周期不会重置准入状态。
URL、身份和认证均为启动参数。有效配置对 URL 和凭据路径脱敏。标签限制为最多 128 个
可打印 ASCII 字符；cluster/node 经 OpenMetrics 转义后的总长度不能超过 256 字节，
node 自动派生时预留 128 字节，保证最大标签与大计数值仍能在 296 KiB 编码预算内输出。

节点内管理类现名为 `ChunkServerAdminEndpoint`，配置类型为 `ChunkServerAdminOptions`，
源文件为 `chunkserver_admin.{h,cc}`，没有旧类名别名。`AdminServer` 保留给未来独立模块。
`--admin-port` 和 `KYTE_ADMIN_PORT` 仍指节点本地管理端口。该入口保持 IPv4 loopback-only；
远端 pull 需同机采集器或受控且有认证的代理，不能直接公开整个无认证管理入口。

## 日志与统计语义

每周期输出以下行，使用同一 `seq` 关联，可按 `metrics_` 搜索：

| 行前缀 | 内容 |
|---|---|
| `metrics_summary` | 节点/集群、采样 wall-clock 毫秒、真实窗口长度、配置周期、当前 inflight 与准入拒绝增量 |
| `metrics_operation` | 每种操作的请求/完成/失败增量、成功存储字节数、QPS、字节率、平均延迟和 P99 桶上界 |
| `metrics_stage` | Append/Read 各阶段采样数、耗时和 P99 桶上界；带 `sample_every` |
| `metrics_io` | 全量收发/物理 IO/选定复制边界字节、tail 命中/未命中、DMA 等待和 IO 错误增量 |
| `metrics_io_resources` | DMA 当前占用/容量、等待增量，采样 IO 期间轮询间隔及进程生命周期最大值 |
| `metrics_error` | 本周期出现的固定错误码及计数，例如 `read_past_end`、`offset_mismatch`、`out_of_memory` |
| `metrics_resources` | 内存总量及分项、累计分配拒绝、tail cache、元数据记录数、journal chunk_journal_sn、最近周期 `chunk_meta_checkpoint` 状态码、store_fenced |
| `metrics_metadata` | 目录已发布/准备中记录、物理 locator、元数据字节当前/峰值/上限、记录上限、配额拒绝及各状态数量，分别列出 broken_readonly 和 broken_not_available |
| `metrics_delivery` | 累计发送/成功/重试/永久拒绝、队列长度、跳过/编码失败、最近 HTTP 状态与成功时间 |

日志中的窗口增量与累计上报来自同一组计数。QPS/平均延迟按真实间隔计算，在线修改周期
也不会错误地固定除以 30。P99 是区间直方图的近似桶上界；落在最后无限桶时
`p99_unbounded=1`，此时 `p99_bucket_upper_us=0` 不表示零延迟。空窗口同样有明确日志。

请求数从收到完整 RPC header 开始计数，包含后续校验/准入拒绝。完成计数在处理退出时增加；
延迟覆盖 header 接收之后的校验、body 接收、等待、存储和响应发送，不是纯设备延迟。
未收到完整 header 的空闲连接不算一次完整请求。成功存储字节与响应交付分开：后续网络发送
失败仍可能已有成功 IO，因此字节计数不等同于客户端确认收到的字节。

Remote Write 使用累计 counter、累计 histogram，发送后不清零；gauges 为采样时当前值。
`kytestore_chunkserver_store_fenced` 表示生命周期持久化失败后的全局隔离状态，标签不带 Chunk ID。
它不表示设备存活：IO 挂起应结合 `queue_depth/queue_oldest_seconds{queue="io_pending"}`、
请求 inflight/oldest 和 IO 完成计数判断。owner 阻塞时采样本身也会延迟。
这版减少时间点和标签数，不随机丢弃请求统计，不计算或上传“节点 p99 的平均值”。
元数据记录数包含等待物理回收和等待目录释放的 Deleted。维护指标共用前缀 `kytestore_chunkserver_maintenance_` 和固定标签 `task`，取值为 chunk_meta_checkpoint、recovery、metrics、rpc_watchdog、retention、blob_audit、tombstones、repair_scrub、root_heartbeat、meta_heartbeat。`interval_seconds` 为 0 表示停用周期触发，`chunk_meta_checkpoint` 此时仍可由满段事件触发。`started_total - completed_total` 可判断是否在途。结合 `running_seconds`、`start_delay_seconds`、`last_status`、`failures_total` 和 `duration_seconds` 直方图可以区分调度推迟与执行变慢。周期汇总日志使用 `maintenance_summary` 和 `maintenance_progress`。[巡检和修复流量指标](chunk-repair.md#maintainer-巡检)

`kytestore_chunkserver_chunk_meta_checkpoint_*` 记录发布的 generation、base chunk_journal_sn、记录数和逻辑文件字节数，以及周期、满段和空跑次数。`barrier_wait_seconds` 表示快照协程等候 journal 写者的时间，`barrier_hold_seconds` 表示取得锁后固定前缀的时间，`snapshot_seconds` 表示本轮锁外构建、同步及发布耗时。三者均为最近一次有效观测的 gauge。retention 记录待处理发布数、失败与已释放文件和字节，重启发现积压时先计为一。recovery 的 repair、reclaim、release 分别计尝试、成功和失败。spdk blob 对账只在完整一轮结束后发布结果，缺失与孤儿是本轮观察值。缓存更新计数 `kytestore_metrics_cached_snapshots_total` 可与快照发布和远端成功数独立查看。

`kytestore_chunkserver_chunk_meta_checkpoint_overlapping_appends_total` 统计快照构建期间取得写者锁并进入 journal Append 的生命周期追加次数，包含后台状态变化。可结合客户端 Create/Seal/Delete 延迟区分并行推进与最终响应时间。`kytestore_chunkserver_journal_segment_rotations_total` 统计成功的满段切换，`kytestore_chunkserver_journal_segment_rotation_seconds` 给出最近一次成功切段耗时。

元数据指标前缀为 `kytestore_chunkserver_metadata_`：`records`、`preparing`、`locators`、
`bytes`、`peak_bytes`、`byte_limit`、`record_limit` 为 gauge，`rejected_total` 为累计 counter；
`state_records{state="writable|sealed|broken|deleted"}` 使用四个固定标签值。字节指标覆盖目录
及 locator 的受管容器分配，不是 RSS；记录上限分别约束两种目录，不把两者计数相加。
Deleted 与尚未提交的 Create 都占相应额度，失败 Create 已保留的空槽只占字节。
配额拒绝也进入统一状态码 `metadata_limit_exceeded` 统计。见 [容量治理](metadata-capacity.md)。

`kytestore_chunkserver_recovery_pending_chunks` 是当前等待后台复查的 Broken Chunk 数，已包含在
`metadata_state_records{state="broken"}` 中。再次读失败时该值保持，成功恢复、确认损坏或删除后减少。
按 Chunk ID 追踪隔离和复查结果可查日志 `chunk_recovery_io_exhausted` 和 `chunk_recovery_retry_complete`。

`kytestore_chunkserver_reclaim_pending_chunks` 单独统计已提交 Deleted、尚在等待物理回收的 Chunk。周期 `metrics_resources` 日志同时打印 `recovery_pending` 和 `reclaim_pending`。后台回收成功日志 `chunk_reclaim_complete` 带 Chunk ID 和原 Delete chunk_journal_sn。

## 线程、预算与失败

- RPC 热路径只更新固定数组计数和直方图，不分配标签、不编码、不发网络、不打印周期日志。
- host 在 owner 上复制固定尺寸快照；后台 `kyte-metrics` 线程使用 helper CPU mask，
  负责日志、编码、Snappy、HTTP/TLS。后台不调用 owner 专属的服务 getter。
- owner → helper 快照队列和待发送队列各最多 4 份；单次编码最多 296 KiB。
  待重试请求保留原值和原时间戳，顺序发送。队列满跳过新采样点，业务累计量继续更新。
  网络重试期间仍消费新快照、打印日志和更新 `/metrics` 缓存。
- 网络错误、5xx 和 429 使用有界退避；数字 Retry-After 最多采用 60 秒。
  其他 4xx 与 3xx 记录永久失败后丢弃该批次，不跟随重定向，不转发凭据到其他地址。
- 无监控 WAL；异常退出会丢失未上报时间点。正常退出尝试发送标准 stale markers，网络等待
  最多一秒；SIGKILL 无法保证退出标记。监控失败不改变业务请求结果。
- `/metrics` 提供后台缓存的 OpenMetrics 1.0 文本。初始快照未就绪、worker 已退出或缓存
  超过当前周期的 3 倍时返回 503，避免无限提供过期数据。监控缺失仍需 freshness/absence 告警。

后台 C++ 分配进入既有总预算；另在启动规划和实际计费中预留 **16 MiB** 给新增 native
线程栈与 C 库开销。预留为资源规划，不是 libc/TLS 分配器自身的硬上限，也不等于 RSS 上界。
接收端失败不能迫使 owner 等网络；日志仍使用既有同步 logger，慢日志设备可能阻塞 helper，
此时有界快照队列会跳过采样。日志设备永久阻塞的有界退出仍需后续 logger 治理。

## 构建与验证

启用 Photon 服务构建时新增 Protobuf compiler/runtime、Snappy、libcurl >= 7.85 依赖，
libcurl 上报需支持异步 DNS；Debian 开发包为 `protobuf-compiler libprotobuf-dev
libsnappy-dev libcurl4-openssl-dev`。标准 schema 集中于 `proto/prometheus/remote_write.proto`，
CMake 生成代码，业务不手工编码 Protobuf。无 Photon 的最小构建不依赖这些库，安装的
Client.so 也不链接 metrics、curl、Snappy 或 Protobuf。

`kytestore_ut --filter metrics` 覆盖编码、累计桶、stale、实际 RPC 计数、周期日志、在线更新、
编码 OOM 恢复、接收端拒绝/背压和 TLS。设置 `KYTESTORE_TEST_PROMETHEUS=/path/to/prometheus`
可额外验证真实 Prometheus 接收、PromQL 及独立 pull 抓取。

直接嵌入 `PhotonChunkServer` 的工具需由自己的 host 管理 reporter 的 `Start/Tick/Stop`；
RPC 统计本身不隐式创建线程。standalone host 已完成这部分生命周期接入。

AdminServer、完整空间/FD 健康指标、集群告警及 logger 异步化仍留待后续。
Append/Read 分层统计已按下节实现；ClientCore 排队和文件后端回调仍未单独计时。
真实设备上的观测性能开销仍单独验收。

## Append 和 Read 分层打点

`io_metrics.h` 集中定义阶段、固定计数器、直方图、资源快照与请求上下文。每个请求只做
一次伪随机采样决定；上下文指针从 RPC 显式传到 LocalChunkStore、ChunkFS、SPDK 完成对象，
不使用普通 thread_local。固定数组，无热路径动态标签、额外分配或锁；原有请求总延迟、
业务错误、字节量和等待次数继续全量统计。`metrics-sample-every=0` 只关分层计时，仍有
计数开销；1/64 是请求采样，不是每 64 次 IO 独立抽样，也不乘以 64 冒充精确总量。

| `stage` | 边界和计数单位 |
|---|---|
| `validate` | 完整 header 后的结构校验和同步准入；没有准入等待队列 |
| `receive` | body 接收，包含增量请求 CRC 和协作让出；拒绝请求的排空也计入 |
| `request_crc` | 头/接收片段的 CRC 计算；是 receive 的部分子项，不含 socket 等待 |
| `writer_wait` | 服务端 per-Chunk mutex 获取；Read 不经过该锁 |
| `chunk` | LocalChunkStore Append/Read 总耗时，包含下面的存储阶段 |
| `tail_wait` / `tail_read` | 等待既有 tail readers；获取旧 tail，含缓存或磁盘读取 |
| `page_work` | Append 页拼装/填充/CRC；Read 验页及 payload 提取 |
| `dma_acquire` | SPDK DMA loan 获取（包括池等待和可能的分配），与 IO 分开 |
| `backend_io` | **每次提交**：SPDK 提交到回调入口；文件后端为 libaio 调用到返回，包含恢复调度 |
| `io_resume` | **每次 SPDK 提交**：回调入口到发起协程恢复；文件后端无该观测点，不伪造 0 样本 |
| `response_crc` | 响应头及 body 校验和，包含其中的协作让出 |
| `send` | writev 发送和协作让出；只承诺写入本地传输栈，不代表客户端收到 |

除标出的 per-submission 阶段外，同一阶段多次进入先累加，然后每个被采样请求记录一个
直方图样本，包括失败路径已经走过的阶段。未进入的阶段不产生样本。
请求聚合阶段在请求结束时入账，per-submission 阶段在 IO 完成时入账；跨上报窗口的计数无需相等。发生异常后的紧急
OOM/Internal 响应不纳入分层发送计时。请求耗时不包含空闲连接等待下一个 header。

阶段之间存在父子关系：receive 包含请求 CRC，chunk 包含 tail/page/DMA/IO；不能将所有
阶段相加，更不能把各层 P99 相加。元数据查找和分配等尚无独立阶段，仍包含在请求/Chunk
总耗时中。Backend latency 包含 SPDK 软件和轮询等待，**不是裸设备延迟**。

导出 `kytestore_chunkserver_stage_duration_seconds_{bucket,count,sum}`，固定标签仅
`operation={append,read}` 和 stage。writer_wait、backend_io 上界为 1/10/100 µs、1/10/100 ms 和 +Inf，其他阶段导出 10 µs、1 ms 和 +Inf。数据 RPC 的端到端延迟保留全部桶，控制 RPC 导出 1 ms、100 ms 和 +Inf。各阶段的本地采样与窗口 P99 使用完整分辨率，空直方图在首次观测后开始导出。
周期日志保留全部采样阶段，关闭计时采样仍上报实际 IO 字节计数。
累计量需使用 rate/increase；日志只输出当前窗口有样本的阶段。微秒计时对很短 CRC 存在
量化误差，少量采样不能可靠推断 P99，诊断期间可重启设为 1。

全量 `*_receive_bytes_total` 是接收的 body 字节；`*_send_bytes_total` 含响应 header。
`*_read_bytes_total` / `*_write_bytes_total` 是已提交物理页字节（含失败提交）；
`*_page_copy_bytes_total` 统计 payload 拼装与提取、请求私有尾页快照和批次页显式复制。
`*_tail_cache_fill_bytes_total` 单独统计填入尾页缓存的页头与有效 payload 字节。新槽清零和缩短尾页时的零填充不计入复制字节。
`*_staging_copy_bytes_total` 统计后端 bounce buffer 复制。它们不包含内核 TCP 复制、
分配器或第三方库内部复制。资源指标 `tail_cache_bytes` 包含已从 LRU 淘汰但仍被在途请求引用的缓存页。
准入决策按固定 reason={accepted,rate,inflight,memory,invalid} 统计。rate 表示固定 QPS 限流，inflight 和 memory 表示用尽请求数或字节预算。
`kytestore_chunkserver_max_qps` 和 `kytestore_chunkserver_max_inflight_requests` 报告当前配置。

`sampled_poll_gap_*` 只覆盖有被采样数据 IO 未完成时相邻 SPDK poll 的间隔；空闲休眠和
第一次 poll 前的等待不计入，后者已包含在 backend_io。DMA pool 的 gauges 由 owner
读取后放入快照，helper 不访问活动池或协程上下文。

验证及写链路归因见 [分层性能报告](../benchmarks/2026-11-17/io-layer-performance.md)。


## 队列监控

以下数据均全量计数，不随 `metrics-sample-every=0` 关闭。owner 在快照时读取，后台线程只编码快照。
`kytestore_chunkserver_queue_{depth,peak,bytes,peak_bytes,entries_total,oldest_seconds}`
只有固定 `queue` 标签，不带 chunk ID 或请求 ID。空队列 depth/bytes/oldest 为 0，peak 为进程生命周期峰值。
队列节点嵌在现有请求/Completion 的栈对象中，进出 O(1)，无需额外分配或遍历等待协程。

| queue / 指标 | 实际含义 |
|---|---|
| `writer_wait` | 服务端已准入、等待同 Chunk 写锁的请求；bytes 为请求 length |
| `tail_wait` | Append 等待已存在的尾页 reader 完成；每个 waiter 按一页计 bytes |
| `dma_wait` | SPDK DMA 池 semaphore 等待者；bytes 为每个等待者将占用的整块池 buffer |
| `io_pending` | SPDK 数据 IO 提交到回调；文件后端为 libaio 调用到返回，含协程恢复；bytes 为物理页字节 |
| `io_resume` | SPDK 数据 IO 已完成回调、发起协程尚未恢复；bytes 保留对应 IO 物理页字节；文件后端无此观测点 |
| `connections` / `connection_limit` | 活跃 TCP 连接与上限，包含等待下一个请求头的空闲连接 |
| `writer_chunks` | 正在持有或等待写锁的 Chunk 锁项数；Read 不持有此锁 |
| 现有 admission inflight / bytes / decisions | 已准入在途请求与拒绝原因；准入失败直接拒绝，没有隐式等待队列 |
| `kytestore_metrics_queue_snapshots/capacity/peak/oldest_seconds` | Remote Write 有界积压，含正在发送/重试的队首；容量 4 |
| `kytestore_metrics_snapshot_queue_depth/capacity` | owner 到 helper 的快照队列，容量 4，满时累加 snapshot_skips；深度为并发近似快照 |

默认每 30 秒的汇总日志新增 `metrics_queue`，含当前深度/字节、最老年龄、本窗口进入次数和生命周期峰值。
即使采样时队列已清空，peak/entries 仍能识别短时拥塞；最老年龄反映当前积压，而非已完成请求延迟。
Remote Write 相关指标采用上一份 owner 快照，网络故障期间本地 `/metrics` 和日志仍可检查。

`io_pending` 是应用看到的未完成数据 IO，不能等同于 NVMe 硬件 SQ/CQ 深度；本次没有导出硬件队列、
内核 TCP backlog、Photon runnable queue 或独立 journal/`chunk_meta_checkpoint` helper 队列。
SPDK 元数据操作不计入数据 IO 队列，需要结合 journal/`chunk_meta_checkpoint` 成功状态和生命周期接口观察。
SDK 中的等待发生在调用方进程，通过其独立 `GetMetrics/GetMetricsText` 获取，见 [Client 观测接口](client-library.md#client-观测接口)。

## 有界存储句柄

`kytestore_chunkserver_handles_{resident,capacity,pinned,peak}` 是当前缓存量、上限、被使用的句柄数
和历史峰值；`handles_{hits,misses,evictions,busy,close_errors}_total` 是累计计数。
标签不含 Chunk ID。周期日志增加 `metrics_handles`，其中计数也是生命周期累计值。
同一 spdk blob 的冷读共享一次打开。不同 spdk blob 可以在同一个 owner 上同时创建、打开和驱逐。
缓存内的句柄全部被借用或正在关闭时，新申请返回 `Busy`。
每盘的 `kytestore_chunkserver_blob_creates_inflight`、`blob_creates_peak` 和 `blob_creates_limit`
分别记录正在执行物理创建的数量、进程内峰值和上限。后两项使用相同的 `kytestore_chunkserver_` 前缀。
`kytestore_chunkserver_blob_creates_rejected_total` 只统计创建名额耗尽的拒绝。
创建阶段从预约 locator 到第一次设备 flush 返回，之后等待生命周期 journal 的请求可以在 `metadata_preparing` 中看到。
周期日志 `metrics_blob_creates` 汇总当前值、峰值、上限和本周期拒绝数。
启动汇总 `empty_fast_paths` 记录跳过数据扫描的空 Chunk 数；`pages` 只计恢复数据页读取，
不包括 SPDK Blobstore 自身元数据枚举或崩溃修复 IO。

## 请求 DMA 与 IO 深度

RPC 读写共用请求 DMA 页后，新增 `kytestore_chunkserver_request_dma_bytes`、
`request_dma_peak_bytes`、`request_dma_capacity_bytes`、`request_dma_resident_bytes` 和
`request_dma_rejected_total`（后四项同样带 `kytestore_chunkserver_` 前缀）。
分别表示活跃借用、生命周期峰值、池容量、缓存驻留和容量拒绝；字节按 DMA 块取整。
周期 `metrics_request_dma` 日志包含这些值和窗口拒绝增量。

`io_wait` 队列表示已经持有请求/周转页、等待实际数据 IO 槽位的操作；`io_pending` 仍只表示已提交 IO。
`dma_wait` 保留短期 IO 周转池的等待语义。请求池按整请求准入，额度不足直接拒绝，没有部分持页等待队列。
页借用覆盖网络收发，慢连接会体现在活跃字节与峰值中；网络超时后归还，已提交 IO 仍须等完成。
配置和复制计数的解释见 [DMA 页直通](dma-zero-copy.md)。

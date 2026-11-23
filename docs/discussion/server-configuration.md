# ChunkServer 配置与启动

统一入口为 `kytestore_chunkserver IMAGE_PATH|nvme://PCI_BDF[/NSID] PORT [options]`。普通镜像路径使用 SPDK AIO，PCIe 地址使用 SPDK NVMe。两种配置共用 spdk blob 和完成队列。

## 单一来源与优先级

后端、RPC、内存、绑核和 metrics 的选项集中在 `chunkserver_options.h`，进程启动选项由 `chunkserver_config.h` 聚合，准入配置见 `admission.h`。
`ChunkServerConfigLoader` 一次构造完整配置并交叉校验，AIO 和 NVMe 共用；
`ChunkServerHost` 统一资源检查、初始化、恢复、RPC/admin、`chunk_meta_checkpoint`、信号和排空。
SPDK factory 只负责构造后端。

**CLI > 环境变量 > 默认值**。选项 `--admin-port=N` 对应 `KYTE_ADMIN_PORT=N`，
其余已注册选项同样将 `-` 换为 `_` 并大写、加 `KYTE_` 前缀。位置参数只有 CLI 来源。
显式 CLI 覆盖环境值时，只校验最终生效的值。重复 CLI 即使值相同也拒绝；未知 CLI、
缺值、负数、溢出、尾随字符和后端不适用选项都拒绝，不再静默忽略。
未知环境变量不作为配置读取。布尔选项可用裸 flag 或 `=true|false|1|0`。

启动输出每项的静态或动态属性、有效值及 `default/environment/command-line/derived` 来源，以及内存规划、
owner/helper CPU、NUMA、FD 和 cgroup 检查结果。`--help` 列出完整注册表。
`--check-config` 仅解析和只读预检查：不创建目录/锁/元数据，不格式化、不初始化 SPDK、
不改变 affinity。检查通过并不保证实际绑定端口、设备打开或 NUMA 策略设置一定成功。

```sh
disk_dir=$(mktemp -d "${TMPDIR:-/tmp}/kyte-config.XXXXXX")
truncate -s 256M "$disk_dir/device.img"
kytestore_chunkserver "$disk_dir/device.img" 17000 --admin-port=17001 --check-config
KYTE_ADMIN_PORT=17001 kytestore_chunkserver "$disk_dir/device.img" 17000 --format-spdk \
  --memory-limit-mib=1024 --fiber-stack-kib=512 --max-connections=64 \
  --max-inflight=64 --cpu=2 --helper-cpus=3,4
# Choose CPU IDs from the affinity mask allowed on this host.
```

## 参数及关系

| 分组 | 选项及默认值 | 约束 / 含义 |
|---|---|---|
| 入口 | 设备路径、`admin-port=0` | 启动输出派生的 `backend=spdk-aio` 或 `spdk-nvme`。端口 0 自动分配，固定非零端口不能冲突。 |
| 身份与心跳 | `node-config-dir=/var/lib/kytestore`、`advertise-address`、`heartbeat-interval-seconds=60` | 节点各进程共享可写持久目录。通告地址默认采用具体监听 IP，通配监听必须指定通告 IP。周期 1–86400 秒，支持在线修改。[注册与接管规则](chunkserver-membership.md) |
| chunk_meta_checkpoint | `chunk-meta-checkpoint-interval-us=60000000`、`chunk-meta-checkpoint-batch-records=256` | 默认每 60 秒检查一次，常规部署建议 10 秒或更长。启动时可用 `--chunk-meta-checkpoint-interval-us=30000000` 调为 30 秒，或设置 `KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US`。0 关闭定时检查，满段通知仍生效。每批 1–65,536 条，可用 `KYTE_CHUNK_META_CHECKPOINT_BATCH_RECORDS` 调整。 |
| 修复与巡检 | `repair-io-mib-per-second=128`、`repair-window-pages=1024`、`scrub-interval-us=10000`、`scrub-pages=32`、`repair-retry-interval-us=30000000` | 均可在线调整。带宽为进程共享正值，巡检周期 0 暂停；批大小 1–64 页。详见[修复契约](chunk-repair.md)与[动态参数表](online-parameters.md)。 |
| 元数据 | `metadata-max-records=10000000`、`metadata-memory-mib=64` | 记录数 1–10000000、字节至少 1 MiB；目录与 SPDK locator 共享字节额度，Deleted 计入；仅启动配置 |
| journal | `journal-segment-records=65536` | 1–10000000；每个事件 4 KiB；即使关闭周期快照，满段也会切换活动文件并通知后台构建快照。未快照的事件积压达到 32 段，或可清理归档达到 32 段时，新的生命周期变更返回 Busy |
| 受管内存 | `memory-limit-mib=1024`、`runtime-reserve-mib=64` | 总预算最小 128 MiB，但完整规划必须容纳各部分；runtime 最小 16 MiB，实际预留计费 |
| 内存规划 | `working-headroom-mib=64`、`tail-cache-mib=64` | 前者为临时分配及 `chunk_meta_checkpoint` 固定工作空间留出规划余量，最小 16 MiB；后者限制 tail cache，0 可禁用；均不是独立内存池 |
| 部署内存 | `rss-headroom-mib=256`、`deployment-memory-mib=0` | RSS 余量最小 16 MiB；非零 deployment 声明至少覆盖受管预算+RSS 余量；不设置 OS/cgroup limit |
| 连接 / 栈 | `max-connections=auto`、`fiber-stack-kib=8192` | 连接数按剩余预算推导，最多取库默认 256；显式值 1–65536 且栈预算足够。自有 fiber 栈 256–8192 KiB、4 KiB 对齐；Photon 内部栈另计 |
| 截止时间 | `request-timeout-us=5000000`、`rejected-drain-timeout-us=250000` | 1–60000000；覆盖整个请求和拒绝请求的丢弃阶段 |
| 管理连接 | `admin-max-connections=4` | 1–16；管理入口独立于工作负载准入，但仍使用进程总预算 |
| 监控 | `metrics-interval-seconds=30`、`metrics-remote-write-url=` | 默认本地日志及 `/metrics`；设置 URL 后主动上传；周期 1–86400 秒，可在线修改。身份、认证与超时见 [metrics](chunkserver-metrics.md) |
| 准入 | `max-inflight=auto`、`max-inflight-bytes=268435456`、`max-qps=200000` | inflight 默认不超过连接数；在线请求上限不能超过启动连接数，在线字节预算不能超过启动值 |
| 延迟观测 | `sample-window-us=10000000` | 统计成功请求的平均耗时、P99 和抖动。限速只依据固定 QPS |
| CPU / NUMA | `cpu=auto`、`helper-cpus=auto`、`numa-node=auto` | 显式 CPU/NUMA <1024；helper 为逗号分隔的不同 CPU；与 owner 分离。NUMA 显式设置时校验 owner 所属节点，并执行内存绑定 |
| 句柄缓存 | `max-open-handles=256` | 范围 1–65536；每进程打开的 spdk blob 上限；环境变量 `KYTE_MAX_OPEN_HANDLES` |
| FD | `fd-reserve=64` | 最少 16；预检查当前 FD、维护任务、连接数、admin 和运行余量能否容纳于 NOFILE；不再按历史 Chunk 文件数计费 |

内存规划包括 runtime/SPDK 外部预留、metrics worker 额外 16 MiB 预留、保守估算的 Photon 内部栈、自有控制/管理 fiber 栈、
RPC 连接栈、元数据子额度、工作余量、tail cache、请求工作区。使用准入字节数与已预留请求 DMA 容量的较大值，payload 不再重复规划为堆缓冲。
自动连接数因此随后端和预算变化，
不再固定假定 256 个 8 MiB 栈都能放入 1 GiB。实际计费仍由统一分配预算执行，
准入字节数不会作为活跃堆分配重复计费。启动规划不是管理请求或退出路径的专属保底池。

检查当前 cgroup v2 `memory.max` 及可见父级限制；有限值小于受管预算+RSS 余量时拒绝。
未挂载/不可见的层级、cgroup v1、宿主物理内存承诺不能由本检查证明。部署仍须自行
配置 cgroup。`deployment-memory-mib` 是校验声明，不会替用户设置进程硬限制。

## SPDK 专属参数

| 参数 | 默认值 / 约束 |
|---|---|
| `meta-dir` | AIO 默认取当前 `IMAGE_PATH.meta`，显式配置优先。NVMe 必须显式给出。目录保存 identity、journal、`chunk_meta_checkpoint` |
| `format-spdk` | false；只用于新设备。已有 Chunk/`chunk_meta_checkpoint`/journal 的目录在预检查阶段拒绝；设备非零头仍由后端拒绝 |
| `spdk-memory-mib` | 256，范围 128–4096；与 DMA 一起预留 |
| `spdk-chunk-mib` | 默认 8 MiB。Create 的物理预留，按簇取整后扣除页头及 footer 得到默认逻辑容量。显式 Create 可按字节指定容量并选择厚或薄分配。修改配置只影响新建的默认 Chunk |
| `batch-pages` / `io-depth` | 64 / 32，均为 1–256；短期 IO DMA 规划为两者乘积 × 4096，数据 IO 深度独立受限 |
| `recovery-io-timeout-us` | 默认 5000000，取值 1–60000000。静态参数，限定启动时每次恢复 IO 的等待时间，覆盖打开映射、读取 header、footer 和扫描可写数据页。 |
| 每盘物理 spdk blob 创建并发 | 取 `io-depth` 与 `max-open-handles` 的较小值，默认 32。创建和数据 IO 分别计数。创建名额已满时返回 `Busy`，可稍后重试。 |
| `request-dma-mib` | 128，1–spdk-memory-mib；整请求页池，含网络持有期。必须能容纳一笔最大合法 IO 的页/块开销；默认 batch-pages 下 64 MiB payload 至少配置 65 MiB。启动按最不利的页内偏移校验，默认 Chunk 容量仅用于估计预热量 |
| `no-dma-cache` | false；同时关闭请求池与短期 IO 池缓存，不取消峰值 DMA 预算 |
| `idle-poll-us` | 50，0–100000 |
| `spdk-aio-interrupts` | 默认 false，仅 SPDK AIO 支持，重启生效。开启后，若 `idle-poll-us` 大于零，原有磁盘 owner 等待完成事件。单路延迟和 CPU 的实测差异见[性能对照](../benchmarks/2026-11-22/foreground-io.md)。 |
| `hugepages` | AIO 默认关闭，NVMe 默认开启且必须事先配置可用 hugepages |

AIO 要求现存、可读写、4 KiB 对齐的普通镜像文件，至少 16 MiB 且能容纳配置的 Chunk。
拒绝符号链接作为镜像。NVMe 地址使用完整 PCI BDF 和可选的十进制 namespace ID，默认 1。预检查确认控制器的 PCI 类别和 userspace driver 绑定；不代替用户
绑定设备，不在 `--check-config` 中打开控制器。格式化与磁盘身份的最终检查仍在有锁的
后端初始化中完成，预检查不替代 TOCTOU 防护。

## CPU 与退出

owner 默认选当前允许的 CPU，所有 RPC/ChunkFS/SPDK completion 在同一 owner 执行。
helper 默认优先同 NUMA 节点的其他允许 CPU；没有时使用其他允许 CPU；只允许一个 CPU
时输出 `shared_cpu=1`，明确共用。这里使用逻辑 CPU，不保证隔离同一物理核的 SMT sibling；
需要独占物理核的部署应显式选择 CPU 列表。

调度定时线程和 journal 过期代清理 helper 各计入 512 KiB 原生栈预算，并绑定 helper CPU。每个启用的维护任务使用一个栈大小为 min(配置协程栈, 512 KiB) 的 owner 协程及两个 FD，调度器另占一个停止 FD。调度 FD 预算随实际启用的任务计算。关闭周期 `chunk_meta_checkpoint` 后保留该任务的协程及两个调度 FD，以处理满段和积压通知。快照 worker 另有一个 eventfd，用于批量长度查询和完成通知。EAL 初始化期间临时暴露
owner+helper mask，并用 lcore map 固定 owner，使 DPDK 控制线程选 helper，随后恢复 owner。
库模式未配置 ThreadPlacement 时保留嵌入方策略。显式 NUMA 策略不被权限/内核支持时启动失败，
不会静默降级；自动模式沿用 OS 内存策略，不声称所有第三方内存都已严格绑定。

收到 SIGINT/SIGTERM 后，服务先关闭 RPC 监听和现有连接，随后停止派发维护任务并在 owner 上等待已提交的工作完成，再关闭后端并释放资源。若设备永久缺失完成事件，外部停机脚本在宽限期后终止进程，待下次启动恢复。[停机脚本](../../scripts/stop-chunkserver.py)

在线字段、HTTP 语义和重启回退到启动配置的行为见 [在线参数](online-parameters.md)。
测试 `server_config` 与 `startup_process` 覆盖解析、真实进程资源限制、只读预检查、
AIO 镜像与 NVMe URI 的参数边界、CPU/辅助线程、在线预算边界、C/SDK 读写及重启。

分层计时启动参数 `--metrics-sample-every=N` / `KYTE_METRICS_SAMPLE_EVERY`，默认 64，
范围 0–1000000：0 只保留全量计数，1 全量计时，N 按请求约 1/N 采样。
上报周期与计时采样率独立；此参数暂不在线修改。详见 [metrics](chunkserver-metrics.md)。

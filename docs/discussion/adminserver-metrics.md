# AdminServer 与标准 metrics 接入设计

更新日期：2026-11-17。状态：ChunkServer 侧第一版已实现；AdminServer 与配套监控部署待后续。
使用方式、实际边界与新增周期汇总日志见 [ChunkServer metrics](chunkserver-metrics.md)。
本文件落实节点主动上报、默认 30 秒聚合，以及可接入用户自建 Prometheus 的要求。

## 协议选择

主动上报统一使用 **Prometheus Remote Write**。发送到 AdminServer 与发送到用户接收端
使用相同的消息和发送器，只改变目标 URL、认证与 TLS 配置；不添加 Kyte 私有消息外壳。
之前讨论的 `MetricFamily + 私有节点信息封装` 不再作为上传协议。

第一版采用已发布的 Remote Write 1.0：HTTP POST、标准 Protobuf `WriteRequest`、
Snappy block 压缩，以及规范要求的 Content-Type、Content-Encoding、User-Agent 和
版本请求头。不能用 gzip、Snappy framed 格式或 OpenMetrics 文本代替该请求体。
截至本次核对，Remote Write 2.0 仍标记为 Experimental；这里选择已发布的公共标准，
不引入内部旧协议兼容分支。[1.0 规范](https://prometheus.io/docs/specs/prw/remote_write_spec/)、
[2.0 状态](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/)。

`/metrics` 则提供标准 OpenMetrics 抓取入口，服务于用户已有的 pull 采集方式。
两种出口共享同一份指标定义与聚合状态，不维护两套业务打点；OpenMetrics 文本并非
Prometheus 的通用 POST 上传格式。[抓取格式说明](https://prometheus.io/docs/instrumenting/exposition_formats/)。

## 数据链路与部署

| 模式 | metrics 数据流 | 目标地址 |
|---|---|---|
| 随系统部署 | ChunkServer → AdminServer 标准请求转发 → 配套 Prometheus | AdminServer 的 `/api/v1/write` |
| 用户已有接收端 | ChunkServer → 用户 Prometheus / Remote Write 接收服务 | 用户配置的完整 Remote Write URL |
| 用户采用抓取 | 用户 Prometheus → 抓取 ChunkServer `/metrics` | 节点 exporter 地址 |

这是对之前“AdminServer 缓存最新值，再由 Prometheus 抓取”的调整：默认推送链路改为
转发标准请求，由 Prometheus 接收并持久化原始采样时间点。AdminServer 不另造 TSDB，
也不把收到的数据重新赋时间戳后作为新采样导出。Grafana 使用 PromQL 查询 Prometheus。

AdminServer、Prometheus、Grafana 可以一套安装包或部署编排启动，但保持独立进程、
资源限制和数据目录。AdminServer 提供运维页面与 Grafana 入口；节点注册、心跳和配置
管理走独立控制接口，不能塞进 Remote Write 的私有 envelope。

Prometheus 自建实例必须显式开启 `--web.enable-remote-write-receiver`，其接收路径是
`/api/v1/write`；不能把任意 Prometheus Web 地址当作可推送端点。外部接收端的完整 URL
可覆盖 AdminServer 派生的默认地址，并支持独立的认证和 TLS 配置。第一版只配置一个
主动上报目的地，避免多目的地重试状态扩大资源占用。[接收端说明](https://prometheus.io/docs/prometheus/latest/querying/api/#remote-write-receiver)。

AdminServer 的转发必须保留上游状态：只有后端接收成功才向节点返回成功；连接失败、
超时或背压返回可识别的失败。转发缓冲、并发和请求尺寸均有上限，不以“进入内存队列”
冒充 Prometheus 已接收。上传协议和 Grafana 入口不依赖节点控制 API 的私有格式。

## 聚合语义与热路径

| 指标类型 | 本地更新 | 默认每 30 秒输出 |
|---|---|---|
| Counter | 精确累计请求数、字节数、错误数 | 累计值；发送后不清零 |
| Histogram | 每次观测更新固定桶、count、sum | 累计 bucket/count/sum；跨节点使用相同桶边界 |
| Gauge | 当前值；需要区间统计时按固定频率采样 | 当前值，以及明确独立命名的区间平均/最大值 |

这里的降采样是减少上报时间点和维度，不是随机丢弃请求计数。延迟分位数由后端基于
直方图计算，不把节点 p99 求平均。进程重启允许累计量复位，并输出进程启动时间。

RPC/ChunkFS/SPDK 热路径仅更新预分配的 owner 本地计数和桶；owner 发布有界快照。
后台线程从快照编码、压缩和发送，遵守 helper CPU 绑定，不跨线程调用 owner 专属 getter。
快照、Protobuf/Snappy 缓冲、HTTP 缓冲与队列都纳入统一预算，外部库未计费分配需显式预留。
不能在 IO 完成路径同步发 HTTP，也不能因监控接收端故障阻塞业务 IO。

标签使用有界维度，例如 cluster、node、server role、operation、固定错误分类。
Chunk ID、请求 ID、offset、动态错误文本不进入标签。启动时校验最大序列数、标签长度、
批次和队列预算；时间间隔默认 30 秒，各节点采用错开的初始相位，减少集中上报。

## 发送与故障语义

发送器集中实现标准的标签校验、毫秒时间戳、同序列时间顺序、状态码处理、退避重试及
已知序列退出时的 stale marker；重试保留原采样时间和值，不能制造新采样。
网络失败和 5xx 退避重试；429 按背压重试；其他 4xx 记录明确原因并停止重试该请求。
这些行为必须用接收端与协议测试验证，不能仅凭 Protobuf 可以解码就宣称完整合规。
[协议语义](https://prometheus.io/docs/specs/prw/remote_write_spec/)。

第一版监控采用有界内存队列，不增加监控 WAL。队列满时跳过新的采样时间点，保留已排队
待重试的请求；计数器继续累计。显式记录跳过次数、队列字节数、重试数及最近成功时间。
因此允许长时间中断造成分辨率下降、进程异常退出造成未发送监控数据丢失，不承诺无损遥测。
这属于资源与可靠性取舍，不能影响 Chunk 数据写入的返回语义。

意外退出无法保证发送 stale marker；推送模式也不会自动获得节点级 scrape `up`。
节点心跳、采样时间与缺失序列告警共同判断健康，不能把 AdminServer 或 Prometheus 可访问
当作所有 ChunkServer 都正常。时钟回拨时不得发送同序列倒序采样，需暂停新采样并报告异常。

Prometheus 官方将 Remote Write 主要定位为采集器间传输，并提示 Prometheus 自身的
Remote Write receiver 适合特定低流量场景。因此，内置后台 Reporter 是满足主动上报要求
的工程选择，并非声称应用直推是官方首选。大规模场景保留 `/metrics` + 用户采集器方案，
再由采集器 Remote Write 到合适后端；容量上限需实测。[协议定位](https://prometheus.io/docs/specs/prw/remote_write_spec/)、
[接收端适用范围](https://prometheus.io/docs/prometheus/latest/querying/api/#remote-write-receiver)。

## 实施顺序与验收

按最新约定先交付 ChunkServer 侧：标准发送器、可配置周期、同周期汇总日志和本地抓取。
独立 AdminServer 后续实现；以下跨服务能力仍为完整监控阶段的验收计划。

1. 建立 `adminserver` 平行模块、HTTP 运维入口和标准上报转发；配套 Prometheus/Grafana
   部署与 provisioning，真实验证接收、PromQL 查询和看板。
2. 建立共享的 `MetricsRegistry`、`MetricsSnapshot`、`MetricsReporter` 和
   `PrometheusRemoteWriteClient`；业务类型集中管理，标准协议使用规范 schema 生成代码。
   不使用匿名 namespace；不把 metrics 依赖传递到用户 Client.so。
3. 接入 ChunkServer 的分层延迟、错误/拒绝原因、内存/空间、journal/`chunk_meta_checkpoint` 指标；
   同时提供共享聚合数据的 `/metrics` 出口，再推广至其他 Server。
4. 使用同一发送器分别直连 Prometheus 和经 AdminServer 转发，验证 counter rate、
   histogram、节点标签、重启复位、序列退出及原采样时间。覆盖超时、429、5xx、无效请求、
   接收端关闭和 OOM，确认失败不会阻塞 IO 或突破监控预算。
5. 验证拉取模式下未启用 receiver 的用户 Prometheus 也可工作；同一目标避免重复采集。
   按多节点序列量实测吞吐/积压，并对比观测关闭与开启的 CPU、内存、吞吐和 P99。

完成上述跨服务联调与性能验证后再标记整个阶段完成。ChunkServer 第一版不表示 AdminServer
或完整可观测阶段已完成，不沿用历史 UT 覆盖率或 SPDK 基准作为新模块的验证结果。

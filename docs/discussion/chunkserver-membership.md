# ChunkServer 节点身份、注册与心跳

本文保留单进程 mock 的设计与测试背景。跨进程 RS 的部署、持久化会话和换址等待以[当前实现文档](../publish/rootserver.md)为准。

每台主机使用一个持久化 `node_id`，每个 ChunkServer 进程管理一个 `disk_id`。RootServer 按这两个 ID 解析当前 RPC 地址。MetaServer 的心跳只携带逻辑 ID 和注册会话。一个 Chunk 的 `unique_id` 仍标识该盘上的 Chunk 实例。[Client 接口与报告字段](../../include/kyte/chunkserver_membership.h)

## 首次启用与重启

| 位置 | 记录与启动行为 |
|---|---|
| 主机共享的 `--node-config-dir` | 默认 `/var/lib/kytestore`，所有 CS 进程使用同一持久目录。首次启动在 `chunkserver.lock` 的独占锁下生成 128 位随机 ID，原子发布文本文件 `chunkserver.conf` 并同步目录。其他盘读取同一个 ID。部署时备份此文件。 |
| 每盘元数据目录 | `disk.conf` 是带版本和 CRC32C 的二进制记录，含随机盘 ID、所属节点 ID 和写序号预留上界。启动先校验 CRC 和归属，错盘退出并记录盘 ID、原节点与本节点。已经初始化的盘若丢失身份文件，需要恢复对应文件。 |
| SPDK AIO / NVMe | 同一身份格式保存在 spdk blobstore 的 super spdk blob，启动用 `spdk_bs_get_super` 定位，然后核对盘和节点 ID。这个逻辑固定入口由 SPDK 管理物理位置。主机元数据目录和数据设备必须配对，首次格式化要求新设备及新元数据目录。SPDK 的写序号上界以 super spdk blob 中的值为准。 |

主机目录和盘元数据目录应分开。旧版盘身份记录缺少所属节点，启动会拒绝挂载。首次部署本版使用新盘，已有数据需保留原盘并另行迁移。同一主机的 CS 使用相同的通告 IPv4，各盘分别绑定自己的 RPC 端口。指定端口 0 会把实际绑定端口上报给 RootServer。监听 `0.0.0.0` 时必须显式指定 `--advertise-address`。需要重启后立即恢复原地址时，应为每个进程分配固定端口。[身份持久化](../../src/service/store_identity.cc) · [SPDK 挂载校验](../../src/chunkserver/spdk_chunk.cc)

## 注册仲裁

| CS 上报场景 | RootServer 的裁决 |
|---|---|
| 新节点，或存活节点在同一 IP 增加另一块盘 | 立即注册。每个进程只报告自己管理的盘，RootServer 合并各盘报告。任意一块盘仍在有效期内即可认为节点存活。 |
| 同一盘以原 IP、原端口重新注册 | 立即返回新会话。旧会话的迟到续约被拒绝。 |
| 更换磁盘，新的盘 ID 复用原 IP 和端口 | 新盘可立即注册。原盘立即从存活盘列表移除，原盘的地址查询返回 `Unavailable`，迟到的旧会话续约返回 `Conflict`。 |
| 同一盘换端口，或整个节点换 IP | 旧地址仍存活时返回 `Busy`、冲突地址和 `retry_after_us`。换 IP 要等旧 IP 上最后一块存活盘到期。 |
| 已知盘试图归属另一个节点 | 返回 `Conflict`。等待或重试不能更改盘的归属。 |

RootServer 用自己的单调时钟计时。截止点为**旧地址最后一次成功上报的接收时刻 + 2 × 当时接受的心跳周期**。恰好到截止点仍须等待，超过后新的注册才可接管。例子中旧周期为 60 秒，最后一次心跳在 12:00:00，12:02:00 整仍返回等待。竞争者的重试及其提交的周期都不会改变旧截止点。[仲裁实现](../../src/service/chunkserver_membership.cc)

## 心跳与服务状态

恢复完成并取得实际 RPC 端口后，maintainer 立即唤醒 `root_heartbeat`。注册成功后立即唤醒 `meta_heartbeat`，随后两项任务独立调度。Root 心跳携带节点 ID、单盘列表、通告 IP、端口和周期。Meta 心跳携带节点 ID、盘 ID 和 Root 会话。等待注册期间管理端口可用，数据 RPC 返回 `Unavailable`。

默认周期为 60 秒，范围 1–86400 秒。启动用 `--heartbeat-interval-seconds` 或 `KYTE_HEARTBEAT_INTERVAL_SECONDS`，运行时可向管理端口发送 `PUT /config`，正文例如 `heartbeat_interval_seconds=15`。两条心跳随即被唤醒。延长周期要收到 Root 的确认才延长本地有效期。调短周期从发送时起收紧本地有效期，即使回包丢失也不会沿用旧的长有效期。

Meta 心跳失败独立记账。Root 短时不可达时，CS 在最后确认的有效期内继续服务，到期后拒绝新请求及等待写锁后尚未执行的修改。已提交给设备的 IO 可以完成。心跳运行在维护任务中，前台使用本地有效期判断。指标可按 `task="root_heartbeat"`、`task="meta_heartbeat"` 查看完成次数、失败次数、最近状态与调度延迟。[启动与调度](../../src/service/chunkserver_host.cc) · [数据 RPC 检查](../../src/transport/photon_chunk_server.cc)

当前两个 Client 均可注入。独立启动的 CS 默认使用各自进程内的 mock。多 CS 仲裁测试共享同一个 Root mock。真实跨进程注册和 RootServer 重启后的会话管理留待接入控制面。[仲裁与失联测试](../../tests/ut/membership_test.cc) · [真实进程启动测试](../../tests/ut/run_startup_process.py)

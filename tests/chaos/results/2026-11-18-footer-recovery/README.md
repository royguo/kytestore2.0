# 单机 ChunkServer 恢复与可用性复测

2026-11-18。主要后端为 `/data00/tmp` 下独占的 64 MiB SPDK AIO 镜像。客户机通过 virtio-blk 访问 ext4，驱动每次启动成功后都由测试检查实际打开镜像的 fd 是否带有 O_DIRECT。故障注入版本通过生产 ChunkServerHost、TCP RPC 和 SPDK Blobstore 提供服务。常规持续读写另用关闭注入的 Release 可执行文件。[测试实现](../../aio.py) [逐轮结果与二进制指纹](summary.json)

**三轮共 231 条场景记录，未发现成功读取与期望字节不符。三轮最终状态均为 `availability_gaps`，退出码 1。** 每轮分别挂住一次读和一次写，共六次 SIGTERM 均需强杀才能在测试中完成重启。471 次启动尝试中，465 次开放服务，另六次按预期拒绝缺失 journal 或错误的 Blob 几何配置。随后恢复正确的元数据或配置，原盘均可重新服务。[种子 20261118](events-20261118.jsonl) [种子 20261119](events-20261119.jsonl) [种子 20261120](events-20261120.jsonl)

## 已实施的恢复约定

- 上层指定 Chunk ID。Create 遇到存活的 Writable、Sealed、Broken 对象返回 `AlreadyExists`，删除或回收过程中返回 `Busy`。回收同步后，显式 Create 可以建立同 ID 的新空 Chunk。全局唯一性和迟到请求由分配 ID 的上层管理。不同历史 ID 的 Deleted 记录仍占目录额度。[API](../../../../docs/discussion/single-node-api.md)
- 生命周期记录使用现有 `chunk_op_journal`。前台操作等待 direct write 和 `fdatasync` 成功才确认。重启从 checkpoint 截止位置回放连续的有效记录。普通 Append 仍按数据 IO 完成回复，恢复长度可能落在一次未确认的请求内。[持久化次序](../../../../docs/discussion/lifecycle-recovery.md)
- 对目录中已知的 Writable Chunk，检查文件末页或 Blob 专用 footer 槽。空 Chunk 也可据有效 footer 恢复为 Sealed。完整扫描成功后，将推断出的状态同步写入同一份 journal，再开放 RPC。错误 ID、CRC 或物理范围会触发相应的完整性校验。恢复过程的轮转只将已记入 journal 的生命周期状态写进 checkpoint。连续整条日志在盘外被回退时，缺失的 Create/Delete 历史仍可能无法识别。[格式校验](../../../../include/kyte/protocol/chunk_format.h) [恢复协调](../../../../src/chunkserver/chunk_recovery.cc)

## 如何判定数据正确

测试端用 seed 独立生成原始字节，校验响应 CRC，再逐字节比对每次需要验证的成功 Read。对崩溃时正在追加的 Chunk，比对恢复后可读的完整前缀和长度，不允许产生新字节。被隔离的 Chunk 必须返回明确错误，另一个健康的 Sealed Chunk 必须可读。人为破坏尾页单独统计，已确认删除的对象不计入 ACK 尾部丢失。[AIO 校验逻辑](../../aio.py) [文件崩溃校验](../../crash.py)

| 验证 | 结果 |
|---|---|
| SPDK AIO 故障矩阵与随机停机 | 108 次定向或概率注入试验实际命中 83 次。78 次在请求或生命周期操作不同阶段 SIGKILL，共恢复 50 个 Writable、17 个 Sealed、11 个按请求 Deleted 的目标对象。排除已请求的删除，样本中已 ACK 尾部丢失为 0 字节。人为损坏、清零和主动删除另计。 |
| 正常负载 | 关闭故障注入的 Release 在同一 PID 连续运行 300.121 秒。8 个 worker 进行了 296 轮建块、混合大小追加、回读、Seal，后续轮次删除并重建同 ID。189,440 对追加/读回共核对 820,237,312 个 payload 字节，另校验每个 Sealed Chunk 的完整内容。未见非预期退出。SIGTERM 与 SIGKILL 各重启一次，均能读原数据并验证封存，最后成功写读新 Chunk。 |
| Seal 恢复 | 每个种子对空、整页、非整页三个 Chunk 收到 Seal 成功后，在测试镜像的 metadata 目录离线裁掉三条完整 journal 记录。设每段最多两条以强制补记时轮转。两次启动均校验长度、seal time、数据、迟到写拒绝和健康 Chunk。第二次启动各 Chunk 的 LSN 保持一致。 |
| 过载、网络与损坏 | 覆盖同核 CPU 竞争、实际收紧受管分配预算、DMA 申请失败、网络断开与帧 CRC、单 Chunk 写延迟 600 ms、QPS 拒绝和多 Chunk 并发故障。故意互换完整物理页（同 Chunk 及跨 Chunk）产生校验错误。已有盘缺 journal 或启动几何参数错误时拒绝开放服务，恢复正确文件或配置后可开原盘。 |
| 文件对照 | 文件后端注入 3 × 20 轮，Release 文件后端进程崩溃另跑 3 × 20 轮。8 次人为损坏 Writable 尾页，共观察到 136 字节回退，均校验保留前缀与后续追加。10 次人为损坏 Sealed footer 均按 Broken 处理。 |
| 单元测试 | Debug 47/47，Release 44/44，最小构建 11/11。清空 profile 后只运行统一 UT，自有生产代码覆盖 5,695 / 6,008 行（94.8%）。 |

## 待决策的生产问题

| 优先级 | 复现与影响范围 | 建议与验收条件 |
|---|---|---|
| P0 | 一个 Chunk 的 Seal 触发同步镜像 flush。人为延迟 200 ms 时，其他 Chunk 的正常整页读从 0.83–1.01 ms 升至 201.28–201.77 ms，管理请求耗时 200.65–201.82 ms，读回数据正确。 | 优先把 AIO flush 提交到原 SPDK owner 的异步队列，收到完成事件后再推进 Seal 和 journal。以其他 Chunk 的非尾页读、管理请求在延迟窗口内完成，且 Seal 等到持久化为验收条件。 |
| P0 | 分别模拟单个读和追加已被设备接受且始终没有完成回调，有余量时其他 Chunk 继续读写。SIGTERM 在两秒观察窗内未能排空，需要外部 SIGKILL。清除注入后从原盘恢复，原先挂起的 Chunk 可继续追加。 | 给排空设置明确期限，监督进程区分单笔挂起和整盘无进展。保留在途 DMA 与回调上下文，确认旧 IO 已结束或已由设备隔离后允许重新开盘。补测底层故障持续跨进程的情形。 |
| P1 | 同 Chunk 的前一笔写延迟 600 ms，后一笔等待写锁。请求期限 150 ms，两个客户端约 219 ms 时断开，约 603 ms 排空。两笔写的正确内容在重启后均可读。 | 将绝对截止时间传到写锁和 IO 槽，在首次修改前复查。已提交 IO 的回包保留 OutcomeUnknown 语义。验收时分别覆盖排队过期和已经开始落盘。 |
| P1 | 对已预热且整页对齐的单页追加，在 io_submit 接收前返回 ENOSPC。API 返回 IoError，目标 Chunk 被持久化为 Broken，重启后读取旧数据返回 ChunkBroken。旁路 Chunk 前后均可正确读取。 | 只在能证明整笔写尚未产生任何副作用时，保留底层 NoSpace 并允许原数据继续服务。部分写或完成状态不明时继续隔离。 |

日志中可以按 Chunk ID、LSN、seal time 查到 footer 补记，以 `io_pending` 深度和最老等待时间识别挂起，再对照 AIO errno 与上层隔离日志。复测提取了这些现场记录。[诊断日志节选](diagnostics.txt)

上述建议保留原 owner 和 DMA 所有权。当前证据限于进程退出和可控故障注入。裸 NVMe 控制器超时/复位、真正掉电、内核 OOM-kill，以及故障持续跨重启仍需专门环境验证。五分钟正常负载与有限种子不足以估计生产丢失概率。

## 复现

在启用 Photon、SPDK 和故障注入的专用构建上执行，输出使用新目录。

```sh
python3 tests/chaos/run.py chunkserver --backend spdk-aio --build-dir BUILD \
  --data-dir /data00/tmp --seed 20261118 --trials 20 --rounds 3 --output AIO_RESULTS
python3 tests/chaos/run.py chunkserver --backend file --build-dir BUILD \
  --seed 20261118 --trials 20 --rounds 3 --output FILE_RESULTS
python3 tests/chaos/crash.py --server RELEASE_BUILD/kytestore_chunkserver \
  --seed 20261118 --trials 20 --output FILE_CRASH_RESULTS
```

最后一条分别使用 20261118、20261119、20261120 三个种子和独立输出目录。完整机器记录包含每轮的命令、注入规则、期望字节、日志与 metrics。复测中修正了两处测试判定：Trim 区间允许 CRC 错误或全零，仍逐字节核对两侧内容；IO 挂起的 gauge 使用晚于故障触发时间的聚合快照，避免读到上一次已发布的零值。

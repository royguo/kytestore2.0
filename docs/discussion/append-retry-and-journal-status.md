# 盘满后的 Append 重试与 journal 故障后的状态查询

2026-11-20 在 `/data00` 上用独立的 64 MiB SPDK AIO 镜像验证。盘满实验使用 Release ChunkServer 和公开 C++ SDK，生命周期对照使用启用故障注入的同版本服务。基线为 `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` 加当时的工作区修改。各版本二进制指纹、RPC 结果和字节摘要见[验证记录](../../tests/chaos/results/2026-11-20-append-retry/summary.json)。

## 大 Append 返回 NoSpace 也可能已写入一部分

对一个已有 317 字节的薄分配 Chunk，用预分配 Chunk 耗尽同一 spdk blobstore 的空闲簇。SDK 发送一次 1,567,488 字节的自动分配 offset 的 Append。已分配簇内的批次写入完成，申请下一簇时设备真实返回 ENOSPC。

| 观察点 | 三个独立镜像上的结果 |
|---|---|
| 首次 Append | SDK 返回 `NoSpace`，assigned offset 为 `UINT64_MAX`。错误详情说明写尾待恢复 |
| 重启前 | GetInfo 的 EOF 为 317，带 `WRITE_RECOVERY_REQUIRED`。原先确认的 317 字节逐字节正确 |
| 正常停止并重启 | EOF 为 1,040,910。新增的 1,040,593 字节逐字节匹配失败请求的前缀 |
| 释放空间，整笔重新自动追加（两轮） | 重试成功，实际起点为 1,040,910。再次重启读到原数据、第一次的前缀和第二次的完整请求，前缀重复 |
| 释放空间，核对前缀后只补剩余字节（一轮） | 从实测 EOF 追加后缀，再次重启的 EOF 为 1,567,805，整段 SHA-256 与预期一致 |

SDK 没有自动重发这笔数据。风险发生在调用方把 `NoSpace` 视为整笔未写并自行重发时。单写者知道原起点和请求内容时，应先等待写尾恢复，核对该范围已落下的字节，再用建议 offset 补写剩余部分。有多个可能写者或缺少权威起点时，先与上层提交记录对账。建议让分布式重试能以结构化方式区分“确定未写”和“写入结果待确认”，两者都保留底层原因。[当前写失败处理](../../src/chunkserver/local_chunk.cc) · [常设盘满用例](../../tests/chaos/aio.py)

当前采用保留有效后缀的方案。恢复保留已落盘的 B 前缀，上层核对建议 offset 的回执后决定如何续写或将该副本标只读。共享尾页上的 A 继续按页校验读取。[当前 Append 语义](single-node-api.md)

## journal 出错后的 GetInfo（已修复）

修复前，对已写入 8,611 字节的 Chunk 发起 Delete，在 journal 写入前和写入后同步前各模拟一次 I/O 错误。两次 Delete 都返回 `IoError`，随后 GetInfo 都返回 `OK / Writable / 8611`，同盘健康 Chunk 的 Read 已返回 `JournalUnavailable`。

| 操作 | 修复前故障期间的 GetInfo | 写 journal 前报错，重启后 | 写入记录后在同步点报错，重启后 |
|---|---|---|---|
| Delete | `OK / Writable` | 目标仍可读，8,611 字节完整 | 恢复为 Deleted，Read 返回 ChunkDeleted |
| Create | `NotFound` | GetInfo 仍为 NotFound | 恢复为空 Writable Chunk |

修复后 GetInfo 在读取内存目录前检查节点的 journal 状态。用相同的四种故障重测，在目标 Chunk、健康 Chunk 和不存在的 ID 上共发起 12 次查询，均返回 `JournalUnavailable`。进程强杀重启后，各目标的返回值与上表的回放结果相符，健康 Chunk 四次均逐字节读回正确。调用方可以在回放完成后据此确认生命周期操作结果。[GetInfo 实现](../../src/chunkserver/local_chunk.cc) · [SPDK AIO 逐项验证](../../tests/chaos/results/2026-11-20-append-retry/journal-fence.json)

同批测试还覆盖网络断连、I/O 截止时间、checkpoint 发布、删除后回收和进程中断。三轮定向测试的 1,536 对常规写读逐字节通过，另跑一轮完整单机矩阵，69 项观测通过。[定向逐项结果](../../tests/chaos/results/2026-11-20-append-retry/targeted-rounds.json) · [完整一轮结果](../../tests/chaos/results/2026-11-20-append-retry/full-matrix.json)

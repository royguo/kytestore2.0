# 进程日志

自有 C++ 代码使用 `kytestore/log.h`，实现在无存储依赖的 `kytestore_util` 中。
Client 和 Server 共用代码；第三方 Photon/SPDK 的日志由其各自组件管理。

```cpp
LOG(ERROR, "operation failed: %s", result.message.c_str());
LOG_EVERY_N_SECONDS(WARNING, 30, "large IO: bytes=%llu", bytes);
```

采用 printf 格式，编译器检查参数类型。支持 INFO/WARNING/ERROR，
`kytestore::logging::SetLevel(Level::OFF)` 可关闭这份链接实例的日志输出。
日志包含级别、monotonic 毫秒、文件和行号，写 stderr；stdout 保留给服务启动信息和 CSV。

稀疏日志每个调用点一个原子时间戳，以 relaxed CAS 选出本时间窗口唯一打印者。
受抑制调用不求值格式参数、不格式化、不分配消息内存、不获取 stderr 锁。
打印使用 2 KiB 栈缓冲，超长消息截断，保留调用前 errno；不额外建日志线程或无界队列。
实际 stderr 写入仍可能阻塞，因此高频路径应使用稀疏日志和计数器，而非每请求打印。

大 IO 在 Client 发送前和 Server 准入后各使用 30 秒限频，提示 16 MiB soft limit、
64 MiB hard limit、实际字节数和 Chunk ID。只有大于 16 MiB 才进入日志逻辑。
Server 同时累计 large_io_requests；RPC CRC 失败累计 rpc_crc_failures，均可通过 admin stats 查看。

测试覆盖时间边界、并发选举、抑制时参数不求值、级别关闭和输出内容。

可靠性诊断增加以下结构化字段，详情见 [故障审查](chunkserver-reliability.md)：

| 事件 | 关联信息 |
|---|---|
| `rpc_failed` | 操作、Chunk ID、offset、length、请求 tag、错误码、原因；每秒限频 |
| `chunk_fenced` | Chunk ID、已观察长度、生命周期 chunk_journal_sn、隔离原因；每秒限频 |
| `journal_append_failed` / `recovery_transition` | Chunk ID、chunk_journal_sn、状态、失败原因或持久化结果 |
| `chunk_recovery_rollback` | Chunk ID、恢复长度、chunk_journal_sn、是否存在非零异常后缀 |
| `spdk_io_failed` | Chunk ID、页号、页数、读写方向、SPDK 返回值；每秒限频 |
| `spdk_completion_pending` | callback 阶段、spdk blob ID、页号、pending 数；等待时每五秒限频 |
| `rpc_stalled` | 最老请求年龄、inflight 数/字节、store_fenced；每五秒限频 |

稀疏日志用于定位与关联，不是完整操作审计。错误总量和隔离状态由累计 metrics 补足，生命周期事实由
journal/`chunk_meta_checkpoint` 保存。挂起日志保留 callback/DMA 所有权，不会把诊断超时当作设备已经取消。

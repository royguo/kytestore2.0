# 代码组织约定

2026-11-17 起，新增和重构代码遵循以下约定：

- 源码、测试、构建脚本和文档示例中的代码注释统一使用英文。根目录的 `README.md` 使用英文，公开 SDK 的示例以可编译的应用为准。
- 不使用匿名 namespace。模块私有操作归入所属类的 private/static 成员；
  有独立职责的辅助逻辑使用具名工具类，不堆积跨领域全局工具函数。
- 状态归入有生命周期的对象。进程级状态确实必须共享时，由具名类封装，
  说明初始化、并发与释放约束；避免隐式可变全局状态。
- 跨模块共享的核心 struct、enum、配置、默认值和协议字段集中定义。
  实现专属的 worker mailbox、RAII guard、句柄等继续放在所属类，避免扩大公共接口。
- 编码/校验和传输/IO 分开；布局、版本、CRC 覆盖范围只有一个定义。
  只支持当前协议，不加入旧格式兼容分支。
- 用户使用 SDK；内部 RPC Client、ClientCore 和 C ABI 保持 Client 命名。
  Client 不能因共享协议而链接 Server、ChunkFS、SPDK 或管理服务。
- Chunk 是单节点数据单元，Blob 是终端用户看到的分布式对象。文档和面向人的诊断统一将其在 SPDK 上的物理对象称为 **spdk blob**。Blobstore 指管理这些对象的存储层。调用上游接口时使用原名，例如 `spdk_blob_sync_md`。
- 优先控制热路径的分配和复制：只读借用参数使用 `const&`、`std::string_view` 或 `std::span`，
  不为比较/切片构造字符串；需要持有的数据明确取得所有权。异步或协程等待期间必须保证借用对象存活，
  会并发变化的状态仍应保留必要快照，不能为了省复制暴露不稳定引用。
- 固定尺寸、枚举映射、标签和能在编译期求值的纯函数使用 `constexpr`；批量缓冲预分配并复用，
  所有权转移用 move 或容器交换。避免对局部返回值滥加 `std::move` 破坏复制消除。
  保持实现简单，用 Release 基准验证关键路径收益，不为语法形式引入复杂模板或自建框架。

| 职责 | 唯一入口 |
|---|---|
| 公开 C ABI 状态/IO 尺寸 | `include/kytestore/c/{status,io_limits,client}.h` |
| 单节点 SDK 参数 | `include/kytestore/chunk_options.h` 管理连接限制、创建容量、预分配与封存参数 |
| 物理分片参数 | `include/kytestore/client/chunk_profile.h` 由 Client、协议、存储和修复共用 |
| Blob 创建契约 | `include/kytestore/blob_sdk.h` 使用 `replica_type.h` 的共同枚举 |
| SDK 和内部 Client 连接选项及默认值 | `include/kytestore/chunk_options.h` 的 `ChunkSdkOptions`，内部别名为 `ClientOptions`，C API 初始化函数复用同一组默认值 |
| 内部 Client ChunkInfo/统计/请求来源 | `include/kytestore/client/types.h`；错误语义在 `client/result.h` |
| Chunk 状态、Page/PageBuffer/ChunkBuffer、KVRecord、恢复统计、journal 记录 | `include/kyte/chunk_types.h` |
| 后端、RPC、admin、进程内存和绑核、metrics、`chunk_meta_checkpoint`、journal 选项与默认值 | `include/kyte/chunkserver_options.h`；准入沿用 `include/kyte/admission.h` |
| 进程配置、内存规划、资源报告 | `include/kyte/chunkserver_config.h` |
| 元数据子额度、容器分配器与容量统计 | `include/kyte/metadata_budget.h`，上限默认值在 `chunkserver_options.h` |
| RPC wire v11 帧及编码 | `include/kytestore/protocol/chunk_rpc.h` 的 `FrameCodec`，不依赖 Photon/Server |
| Photon 帧传输/截止时间 | `include/kyte/photon_wire.h` 的 `PhotonWireIO` |
| 数据 page / Sealed footer | `include/kyte/protocol/chunk_format.h` 的 `ChunkFormat` |
| 页和元数据共用的小端字段编解码 | `include/kyte/protocol/metadata_encoding.h` 的 `MetadataEncoding` |
| identity / journal / `chunk_meta_checkpoint` | `include/kyte/protocol/metadata_format.h` 的领域格式类 |
| SPDK 持久映射属性 | `include/kyte/protocol/spdk_mapping.h` 的 `SpdkMappingFormat` |
| admin HTTP 边界 | `include/kyte/protocol/admin_http.h` |
| 节点本地管理入口 | `include/kyte/chunkserver_admin.h` 的 `ChunkServerAdminEndpoint`；独立模块才称 AdminServer |
| metrics 快照、计数与桶 | `include/kyte/metrics_types.h`；编码与 reporter 接口在 `include/kyte/metrics.h` |
| IO 分层阶段、请求上下文和资源统计 | `include/kyte/io_metrics.h`；显式传递，不用 thread_local 当前请求 |
| 标准 Remote Write schema | `proto/prometheus/remote_write.proto`，CMake 生成代码；无私有上传外壳 |
| 通用数字解析、时间、线程 ID | `include/kytestore/system_util.h` 的 `SystemUtil` |
| 元数据 FD/目录资源及同步 IO | `include/kyte/io_util.h` 的 `IoUtil` |
| Photon 栈/安全 fiber 构造 | `include/kyte/photon_memory.h` 的 `PhotonMemory` |
| 辅助线程 affinity | `include/kytestore/thread_placement.h` 的 `ThreadPlacement` |
| 启动预检查 / 策略作用域 | `include/kyte/process_resources.h` 的 `ProcessResources` |

检查当前构建目录对应的源码时，可从仓库根目录运行 `rg -n 'namespace\s*\{' include src tools tests`。同一模块的实现和测试分别使用具名作用域，文件私有状态应保留内部链接。

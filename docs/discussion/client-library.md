# SDK 与 Client Library

SDK 分为直连一个 ChunkServer 的 Chunk 接口和面向终端应用的 Blob 接口。现在可运行的入口是 `kytestore::Sdk::Chunks()`，也可以直接构造 `kytestore::ChunkSdk`。Blob 的公开头文件只定义契约。

| 调用方 | 操作对象及地址 | 创建参数 | 追加和返回值 |
|---|---|---|---|
| 单节点工具、测试和上层存储客户端 | `ChunkSdk` 连接一个 host/port，以本地 `chunk_id` 操作 | 使用盘默认值，或指定容量（用户字节）和是否预分配 | `AppendChunk(id, expect_offset, data)` 校验该 Chunk 的逻辑 EOF。回执提供本机的写入起点、EOF、节点、盘和实例。 |
| 终端应用 | `BlobSdk` 创建一个逻辑 Blob，持有 `Blob` 句柄。一个 Blob 由顺序排列的 Chunk 组成 | `BlobCreateOptions` 必须指定 `ReplicaType`，模式在创建时确定，对整份 Blob 生效 | `Blob::Append(data)` 由未来的实现维护各 Chunk 游标，返回 Blob 内的逻辑起点和确认字节数。`Blob::Read(blob_offset, length, output)` 使用同一地址空间。 |
| 副本放置与修复 | 内部 Client 向指定盘创建已经选好的副本或 EC 分片 | `ChunkCreateProfile` 包含物理角色、分片号和几何参数，CS 把这些标签写入本地 header | 多副本确认策略属于上层。单节点写入只比较本地 EOF。 |

Blob 目前只有可编译的接口契约。逻辑 ID、持久映射、重开和写者接管在分布式控制面阶段确定。文中的 spdk blob 是存放一个本地 Chunk 实例的物理对象，终端 Blob 可以横跨多个 Chunk 和磁盘。[Chunk 接口](../../include/kytestore/chunk_sdk.h) · [Blob 契约](../../include/kytestore/blob_sdk.h)

## 模块与命名

```mermaid
flowchart LR
  S["Sdk::Chunks() / ChunkSdk"] --> C["Client C ABI"]
  J["未来 Java SDK / JNI"] -.-> C
  C --> R["ClientCore"]
  R --> P["ChunkServerClient"]
  I["InternalChunkClient"] --> P
  P -->|TCP v11 + frame CRC32C| V["PhotonChunkServer"]
  V --> A["AdmissionController / LocalChunkStore"]
  A --> F["PhotonFileChunkFS / native AIO"]
  A --> B["PhotonSpdkChunkFS / Blobstore / bdev"]
```

`Client C ABI → ClientCore → ChunkServerClient` 编入 `libkytestore_client.so`。
共享库不包含 ChunkServer、LocalChunkStore、文件后端、journal、`chunk_meta_checkpoint` 或准入控制实现。
内部服务已经有 Photon owner 时，可以直接复用 `ChunkServerClient`，不必绕经语言 SDK。

| 层 | 名称及文件 | CMake target / 产物 |
|---|---|---|
| 公共 C++ SDK | `Sdk`、`ChunkSdk`、`BlobSdk`、`Status`。[sdk.h](../../include/kytestore/sdk.h) | `kytestore_sdk_cpp` / `KyteStore::sdk_cpp`，header-only |
| 稳定 C 边界 | `kytestore_client_t`、`kytestore_client_*`、`kytestore_chunk_*`；[client.h](../../include/kytestore/c/client.h) | `kytestore_client` / `KyteStore::client`，`libkytestore_client.so` |
| Client 运行时 | `kytestore::client::ClientCore`；[client_core.h](../../include/kytestore/client/client_core.h) | `kytestore_client_core`，内部静态库 |
| ChunkServer RPC 代理 | `kytestore::client::ChunkServerClient`；[chunkserver_client.h](../../include/kytestore/client/chunkserver_client.h) | `kytestore_chunkserver_client`，内部静态库 |
| 服务端运行模块 | RPC handler、文件后端、journal、恢复、`chunk_meta_checkpoint`、管理接口和 runner | `kytestore_chunkserver_runtime`，内部静态库 |
| 服务端程序 | [chunkserver.cc](../../tools/chunkserver.cc) | `kytestore_chunkserver` |

未来的 Blob 实现组织位置解析、跨 Chunk 映射与确认策略。Chunk 的 ClientCore 只访问指定的 ChunkServer。Java 对外类建议 `KyteStoreSdk`；
JNI 调用这里的 C ABI。Java binding、RootServer/MetaServer 的路由逻辑尚未实现。

原 `PhotonChunkClient` 保留为 `ChunkServerClient` 的源码兼容别名。
`InternalChunkClient` 已直接使用新代理。旧 `kyte_photon` 变为测试/demo 的 INTERFACE 组合 target；
正式客户端和独立服务端分别链接自己的实现。

## 运行与接口契约

当前版本已经提供有界 RPC 连接池、跨 Chunk 并行、同 Chunk 写聚合、精细错误码和 GetChunkInfo。
一个 handle 保持一个私有 OS/Photon owner；普通用户线程无需接触 Photon。

| 用户接口 | Client C ABI | 语义 |
|---|---|---|
| `CreateChunk` | `kytestore_chunk_create` | 上层传入 ID。已占用返回 AlreadyExists，回收中返回 Busy，回收完成后可显式新建空 Chunk |
| `CreateChunk(id, options)` | `kytestore_chunk_create_with_options` | 指定正的逻辑容量和预分配策略。 |
| `AppendChunk(id, expect_offset, data)` | `kytestore_chunk_append_with_result` | 必须给出逻辑起点。CS 不匹配时回传本地 EOF、节点、盘和实例。 |
| `ChunkAppendTask::Write(sdk, data)` | 同上 | 写任务保存一个 Chunk 的 expect_offset，回执成功后推进。 |
| `MarkChunkReadOnly(mismatch)` | `kytestore_chunk_mark_readonly` | 客户端显式隔离回执所指 Chunk，服务端核对实例和 EOF 后提交 journal |
| `ReadChunk` | 内部使用 `kytestore_chunk_read_allocated` | 精确读取；失败字符串为空 |
| `ReadChunkInto` | `kytestore_chunk_read_into` | 借用目的 buffer；失败后丢弃可能收到的部分内容 |
| `GetChunkInfo` | `kytestore_chunk_get_info` | observed size / capacity / preallocate / 五种状态 / seal time / chunk_journal_sn / 恢复标记 |
| `TrimChunk / SealChunk / DeleteChunk` | `kytestore_chunk_trim / seal / delete` | 维护操作仍与同 Chunk 写入串行 |

原 C `kytestore_chunk_read` 保留失败不修改输出 buffer 的契约。
单次 Append/Read（含 ReadInto）soft limit 为 **16 MiB**（稀疏 WARNING），
hard limit 为 **64 MiB**（超出返回 `KYTESTORE_REQUEST_TOO_LARGE`）。4 MiB 只是聚合目标，
合法大请求独立发送。默认在途预算 256 MiB，资源暂时不足仍返回 Busy。
SDK Read 通过分配回调在预留成功后复用最终字符串，直接接收并校验整帧 CRC，失败清空输出。
普通 Append ACK 表示 IO 完成。已发出的 RPC 在完整响应到达前断连时，读、查询和修改均返回 OutcomeUnknown。读可重新发起，修改交给调用方对账。追加在收到成功响应后填入实际起点，失败时保留 UINT64_MAX。
完整的边界检查、状态码表、异常停机对账、并发与资源生命周期见
[单机 API 契约](single-node-api.md)，性能和连接数建议见 [性能记录](../benchmarks/2026-11-17/single-node-performance.md)。

RPC 使用 wire v11。每条连接先发送 BindTarget，确认目标 node_id 和 disk_id。连接池共享这对 ID 与地址版本。握手发现错盘立即重查，连接或普通请求连续失败默认三次后重新查址并握手。未发送任何字节的业务请求可在原期限内重试一次，已发出、结果未知的写入由调用方对账。[目标绑定与重连](../publish/sdk.md#target-binding-and-reconnection)
C 头文件仅使用固定宽度整数、指针、opaque handle、分配回调和调用方所有的错误缓冲区。
原 options/init/open 布局保留；新增 options_v2/init_v2/open_v2，C++ SDK 使用 v2。
标准库对象和异常不跨越 C ABI；ELF SONAME 为 `libkytestore_client.so.4`，
符号版本为 `KYTESTORE_CLIENT_4`，只导出 24 个 `kytestore_*` 函数。

## 编译与安装

依赖版本见 [THIRD_PARTY.md](../../THIRD_PARTY.md)。Photon 的静态库及其他静态依赖必须支持 PIC，
以便链接进共享库；本次使用固定 SHA 的 Photon，以 `CMAKE_POSITION_INDEPENDENT_CODE=ON` 构建。
服务端及库内部使用 C++20；安装后的 C++ SDK 仅要求 C++17，C API 可由 C 编译器直接使用。
仓库程序默认链接 jemalloc，需要其开发库；可用 `-DKYTE_PROCESS_ALLOCATOR=system`
选择系统分配器（包括只构建 Client 的场景）。Client 共享库本身不强制宿主使用 jemalloc。

```sh
cmake -S . -B build-client -DCMAKE_BUILD_TYPE=Release \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=OFF -DBUILD_TESTING=ON \
  -DPHOTON_ROOT=/path/to/photon-build \
  -DLIBAIO_LIBRARY=/path/to/libaio.so \
  -DCMAKE_INSTALL_PREFIX=/path/to/kytestore-install

# Build the Client independently of the server and storage modules.
cmake --build build-client --target kytestore_client -j4
# Build the standalone server.
cmake --build build-client --target kytestore_chunkserver -j4

cmake --build build-client -j4
ctest --test-dir build-client --output-on-failure
cmake --install build-client
```

`KYTE_ENABLE_PHOTON=OFF` 仍保留不依赖 Photon 的默认构建；不会生成本页的新 Client/SDK 目标。
安装目录包含两层 SDK 的公开头文件、C ABI、共享库及 `KyteStoreClient` CMake package，不安装内部 Photon 或服务端头文件。
运行时仍需系统提供 libaio、C/C++ runtime 等动态依赖；若依赖安装在非标准位置，应配置动态加载器搜索路径。
服务端可执行文件在构建目录中，本次安装规则仅发布 Client/SDK。

外部工程只需：

```cmake
find_package(KyteStoreClient CONFIG REQUIRED)
target_link_libraries(my_cpp_app PRIVATE KyteStore::sdk_cpp)
# For a C application, use target_link_libraries(my_c_app PRIVATE KyteStore::client).
```

配置工程时设置 `-DCMAKE_PREFIX_PATH=/path/to/kytestore-install`，无需提供 Photon 或仓库内部 include 路径。
例如 C++ 调用：

```cpp
#include <kytestore/sdk.h>

int main() {
  kytestore::Sdk sdk;
  auto& chunks = sdk.Chunks();
  kytestore::ChunkSdkOptions connection;
  connection.port = 19000;
  if (!chunks.Open(connection).ok()) return 1;
  if (!chunks.CreateChunk(42, {128ULL << 20, false}).ok()) return 2;
  auto appended = chunks.AppendChunk(42, 0, "hello");
  if (!appended.ok()) return 3;
  std::string data;
  if (!chunks.ReadChunk(42, 0, 5, data).ok() || data != "hello") return 4;
  kytestore::ChunkSealOptions seal{};
  seal.final_size = 5;
  seal.revision = 1;
  seal.seal_time = 1;
  seal.unique_id = appended.info.unique_id;
  if (!chunks.SealChunk(42, seal).ok()) return 5;
  return 0;
}
```

启动 `build-client/kytestore_chunkserver /path/to/disk 19000` 后再运行应用；示例使用尚未创建过的 Chunk ID。
数据监听地址可配置，管理端口固定 loopback。GetChunkInfo 查询当前盘的观察信息。

## 验证

启用 Photon 后，CTest 中的 `client_library_process` 分别启动独立服务端、纯 C 程序和 C++ SDK 程序。
它验证六种操作、二进制内容、文件长度、12 个跨 Chunk 调用线程、同 Chunk 任务游标与并发显式 offset、多个 SDK handle、移动所有权，
以及正常服务重启后的 Writable/Sealed 恢复与继续追加。既有 `photon_file_process` 另覆盖 SIGKILL 后恢复。
`client_runtime` 用可控 TCP peer 检查失联、结果未知、不重放、数量/字节预算、超时、闲置后分段响应及 Shutdown 排空。
`client_parallel` 检查并行 channel、单写聚合、容量拆分、聚合结果未知与直接读取失败。
`client_module_boundaries` 检查共享库导出符号与服务端/客户端实现隔离。

安装后再从独立 CMake 工程验证：

```sh
cmake -S tests/ut/installed_consumer -B build-consumer \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH=/path/to/kytestore-install \
  -DKYTESTORE_CHUNKSERVER_EXECUTABLE=/absolute/path/to/build-client/kytestore_chunkserver
cmake --build build-consumer -j4
ctest --test-dir build-consumer --output-on-failure
```

独立安装包的验证项目见 [CMake 消费端](../../tests/ut/installed_consumer/CMakeLists.txt)。


## Client 观测接口

`ChunkSdkOptions::metrics_sample_every` 默认 64，与 ChunkServer 的同名设置独立；0 只保留计数与队列，
1 全量计时，N 按有效 Append/Read 请求以 1/N 概率采样（范围 0–1000000）。
`ChunkSdk::GetMetrics(ChunkSdkMetrics&)` / `kytestore_client_get_metrics` 返回固定大小、无指针的快照；
`ChunkSdk::GetMetricsText(std::string&)` / `kytestore_client_metrics_text` 导出 OpenMetrics 1.0 文本。
C 快照调用方初始化 `struct_size=sizeof(snapshot)`、`version=KYTESTORE_CLIENT_METRICS_VERSION`。
C 的 GetInfo 输出使用 `KYTESTORE_CHUNK_INFO_VERSION`，其中 `preallocate` 表示创建时选定的策略。
文本接口 `NULL,0` 可查询所需大小（含 NUL），小缓冲区返回 InvalidArgument 且不修改缓冲区；
生产 exporter 可直接预留 `KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY`（128 KiB），避免两次查询间长度变化。

```cpp
kytestore::ChunkSdkOptions options;
options.port = 9000;
options.metrics_sample_every = 64;
kytestore::ChunkSdk sdk;
auto status = sdk.Open(options);
if (status.ok()) {
  kytestore::ChunkSdkMetrics snapshot;
  status = sdk.GetMetrics(snapshot);
  // Inspect snapshot.queued, snapshot.oldest_queued_us and snapshot.active_channels.
}
```

客户端指标属于应用进程中的一个 SDK handle，用户 exporter 可为不同 handle 添加受控的实例标签。
SDK 内部不启动 HTTP listener 或额外上报线程，也不把客户端指标混入服务器自身的快照。
纯 C/C++17 消费者不需要 Photon、Prometheus、Curl 或 protobuf 头文件。
C options_v2 按当前大小严格校验，新增采样字段后需重新编译；不接受旧 v2 布局。

| 计时口径 | 阶段 | 边界 |
|---|---|---|
| 每个原始请求 | bridge_wait | 首次获取 ClientCore 原生桥接锁 |
| 每个原始请求 | prepare | Read 资源预留后在调用线程执行分配回调，含再次获取桥接锁 |
| 每个原始请求 | queue_wait | 入队到被选中或取消，包含等待 channel、同 Chunk writer 和 owner 调度 |
| 每个原始请求 | execute | 被选中到结果就绪，包含聚合组共享的执行时间 |
| 每个原始请求 | caller_resume | 结果就绪到调用线程醒来并重新取得锁 |
| 每个原始请求 | total | 通过参数校验后到 ClientCore 返回前；含上述阶段及其间的管理工作 |
| 每个派发组 | select / dispatch | owner 扫描队列、选择聚合组；选择完成到 lane 协程运行 |
| 每个派发组 | prepare | 建连、offset/capacity 查询和拆批准备 |
| 每个派发组 | request_crc / request_crc_work | 请求整帧 CRC 阶段总时间；其中真正执行 CRC 的片段时间，不含协作让出 |
| 每个派发组 | send / response_wait | writev 到本机传输栈完成；等待完整响应头 |
| 每个派发组 | response_body / response_crc | 接收响应体并校验；头和响应片段的 CRC 计算 |

派发组采用首请求的采样决定，避免“任一 fragment 被采样就采整个组”造成大聚合组过采样。
一个组即使包含 32 个请求，CRC 也只入账一个组样本；容量不足拆成多个 RPC 时，阶段累加到原派发组。
`groups` 表示派发组数，不等同于网络 RPC 数（准备失败可能未发送，拆批可能发送多个 RPC）。
每请求计时和每组计时是不同口径，`execute` 与 group 阶段重叠，`request_crc_work` 包含于
`request_crc`，响应 CRC 也与 body 接收部分重叠；不可直接相加，更不能将各层 P99 相加。
无采样阶段不生成观察样本，微秒级的极短操作可能记录为 0。

所有队列/请求/拒绝计数保持全量。快照 version 2 包含 queued、preparing、executing、completing、inflight 及字节预算，
排队最老年龄、峰值、受活跃 writer 阻塞的请求数、active/peak/retired channels、请求/字节拒绝数及排队超时数。
queued_bytes 是排队请求的预算占用（8192 + 2 × payload），不是纯网络 payload。
峰值自 handle 创建累计；失败和关闭路径同样归还资源。参数校验直接拒绝的请求没有进入 ClientCore 计数。
快照在已有桥接锁下复制，writer_blocked 扫描当前排队请求；文本编码在锁外执行。
建议低频抓取（例如 30 秒），不要将文本编码放入每请求回调。

详细性能与队列覆盖见 [客户端计时与队列报告](../benchmarks/2026-11-17/client-metrics-performance.md)。

## 排队与内存上限

`max_inflight_requests=256` 与 `max_inflight_bytes=256 MiB` 同时限制一个 Client handle
的 preparing + queued + executing + completing。每个请求保守计费 `8192 + 2 × payload_length`，
非数据请求计费 8192；聚合不解除单请求额度。Read 分配回调只能在取得额度后执行。
RPC 已完成但调用线程尚未取回结果时仍占额度，避免慢调用线程绕开 Read 内存限制。
单请求超过总预算返回 RequestTooLarge；暂时没有额度返回 Busy，尚未发送请求，不等待一个无界外部队列。
排队超时、分配失败、关闭、通道异常和完成领取均归还额度；调用方提供的 buffer 必须存活至返回。

快照与 OpenMetrics 提供 request_limit / byte_limit、inflight_peak_bytes、completing_requests 等。
这是每 handle 的准入预算，不是整个宿主进程的 RSS 限制：应用自己创建的线程/输入、已返回的 Read
结果、多个 Client handle 和固定运行时栈仍须由应用规划。不要建立无界重试线程队列。

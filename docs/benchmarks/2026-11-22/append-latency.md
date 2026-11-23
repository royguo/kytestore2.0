# 单路 4 KiB Append 延迟分布

2026-11-22 北京时间 17:37–17:44，独立 C++ SDK 进程通过 loopback TCP 写入独立 ChunkServer。GCC 12 + libstdc++ 的常规请求 P50 为 **475.2 µs**，P99 为 **967.6 µs**。Clang 16 + libc++ 16 分别为 **468.2 µs** 和 **934.8 µs**。两者耗时最大的阶段都是 spdk blob 提交写至得到回调。同步 SDK 调用线程的唤醒也有显著尾延迟。[构建指纹与结果](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

## 工作负载与版本

- 工作区以 `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` 为基线，包含未提交的生命周期、RPC、主链路和本轮双标准库修改。生产 Release，jemalloc，硬件 CRC32C，故障注入和覆盖率关闭。Client ABI 7，wire v15。
- Intel Xeon Platinum 8582C，KVM，Linux 5.15.120.bsk.3-amd64。服务端 owner 使用 CPU 8，客户端使用 CPU 9–11。SPDK v25.09 AIO 使用 `/data00` 上的 ext4 文件，来宾可见设备为 virtio `/dev/vdb`。检查了服务进程持有的镜像描述符使用 `O_DIRECT`。owner 轮询写完成，普通 Append 返回前无额外的逐笔 flush。
- 一个同步生产者、一条连接、一个预分配的 Writable Chunk，批大小和请求深度均为 1。每轮顺序追加 3,072 次，每次 4,096 B。Create、GetInfo、输入生成和数据校验均在 SDK 计时区间外。服务端运行真实的 journal 和 maintainer，checkpoint 周期 60 秒，metrics 周期 30 秒，没有待修复的 Chunk。
- 每种工具链各六轮常规组和六轮诊断组。常规组按默认 1/64 采样时延，关闭请求 trace。诊断组逐笔采样指标，每 17 笔强制打印一笔 trace。所有 73,728 笔 Append 均核对返回的 offset 和 EOF，24 个服务实例均在重启后通过完整数据回读。独立进程的分位数按单笔样本合并计算。[逐笔 SDK 数据](../../../tests/benchmarks/results/2026-11-22-append-latency/standalone-calls.csv.gz) · [每轮结果](../../../tests/benchmarks/results/2026-11-22-append-latency/trials.csv)

## SDK 往返与服务端分段

| 常规组，每种工具链 18,432 笔 | 均值 µs | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|
| GCC 12 + libstdc++ | 496.3 | 475.2 | 755.0 | 967.6 |
| Clang 16 + libc++ | 480.2 | 468.2 | 728.0 | 934.8 |

下表取 GNU 构建的 1,080 笔强制 trace。SDK 调用起止和 CS 的 `start_mono_us` 使用同一主机的单调时钟。四段在同一笔请求上可以相加。占比用各段耗时总和除以端到端耗时总和，分位数按各段独立计算。[匹配的 SDK 和 CS trace](../../../tests/benchmarks/results/2026-11-22-append-latency/standalone-traces.csv.gz)

| 同一请求的互斥区间 | 均值 µs | 占比 | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|---:|
| SDK 进入 Append → CS 收到首批请求头字节 | 39.4 | 7.7% | 21.5 | 65.1 | 365.6 |
| CS 收到请求头至准备回复期间，扣除后端 IO | 7.9 | 1.5% | 8 | 10 | 21 |
| spdk blob 提交写 → owner 收到完成回调 | 330.7 | 64.3% | 254 | 502 | 830 |
| CS 准备打印 trace 并发送响应 → SDK 返回 | 136.2 | 26.5% | 167.3 | 246.5 | 326.4 |
| **完整 Append** | **514.2** | **100%** | **477.4** | **785.3** | **1,072.6** |

CS 从收到头部到准备回复平均用了 338.5 µs。后端区间涵盖 spdk blob、Linux AIO、文件系统、虚拟块设备以及 owner 观察到完成回调的时间。最后一段含同步日志、响应发送、loopback 交付、Client 收取回执并唤醒 SDK 调用者。常规组单独测量了没有强制日志时的用户延迟。

**一笔实际请求**。第 4 轮的 `trace_id=7001003` 位于诊断组端到端 P50。四段分别为 **21.436 + 9 + 244 + 202.949 = 477.385 µs**。其中 Client 入队至选中 12 µs，请求 CRC 1 µs，发送 5 µs。CS 组页 1 µs，提交槽位等待在微秒精度下为 0。Client 完成请求到调用线程恢复用了 **178 µs**。[两端原始记录](../../../tests/benchmarks/results/2026-11-22-append-latency/example.log)

| 更细的观测区间，包含在上表中 | 均值 µs | P50 µs | P99 µs |
|---|---:|---:|---:|
| Client 请求入队 → dispatcher 选中 | 13.0 | 11 | 26 |
| Client 计算请求 CRC / 发送请求 | 1.3 / 10.6 | 1 / 5 | 4 / 27 |
| CS 接收请求体 / 计算请求 CRC | 1.7 / 0.5 | 2 / 0 | 4 / 2 |
| CS 准入 / 等待同 Chunk 写者 | 0.1 / 0.1 | 0 / 0 | 1 / 1 |
| CS 组页和页 CRC / 获取 DMA | 0.8 / 0.3 | 1 / 0 | 2 / 1 |
| CS 等 IO 提交槽位 / IO 回调后恢复协程 | 0.2 / 0.9 | 0 / 1 | 1 / 2 |
| Client 等响应头 / 接收和处理响应体 | 408.7 / 1.2 | 387 / 1 | 943 / 3 |
| Client 标记完成 → 调用线程恢复 | 72.9 | 12 | 273 |

Client 等响应头的区间覆盖服务端 IO，CS 收包过程中也会计算 CRC。微秒分辨率会将小于一微秒的操作记录成 0。端到端最慢的 11 笔中，有 9 笔以后端 IO 为最大区间，另外两笔主要耗时位于服务端准备回复的区间之外。[分阶段分布及 P99 样本](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

## 为什么 SDK 有时需要约 200 µs 才能返回

在 GNU 构建上另做三对测试，关闭所有服务端请求 trace，每笔读取 Client 阶段指标。未开启内核分析的 9,216 笔中，Client 标记完成到调用线程恢复的 P50 为 **12 µs**，P95 为 **209 µs**，P99 为 **281 µs**。同步 SDK 路径本身存在这个尾部。[调用线程测量结果](../../../tests/benchmarks/results/2026-11-22-append-latency/scheduler.json)

另外 9,216 笔在 Linux `perf` 下运行。只采集目标 SDK 调用线程的 `sched_waking`、`sched_wakeup` 和 `sched_switch`。9,204 笔能在同一次 Append 内匹配唯一完整序列。其中 2,735 笔的 Client 恢复时间至少为 100 µs，平均 **180.2 µs**。内核启动唤醒到线程变为 runnable 平均 **170.2 µs**，runnable 到切换上 CPU 平均 **2.6 µs**。2,734 次切入调用线程时前一个运行的是来宾 idle 线程。优先验证同步 Client 跨线程通知和空闲 vCPU 唤醒的代价。进一步区分宿主机调度与物理 CPU 休眠需要宿主机观测。[逐笔调度样本](../../../tests/benchmarks/results/2026-11-22-append-latency/scheduler-calls.csv.gz)

## 按实际写入大小对照磁盘

每个 4,096 B 数据页有 14 B 页头和 4,082 B 用户载荷。按本次顺序写的偏移计算，每轮 3,072 笔逻辑 Append 有 **3,063 笔写 8 KiB，9 笔写 12 KiB**，合计 25,202,688 B。内嵌基准的计数器交叉验证了两种构建的总字节数，每轮均为 3,072 条 RPC、3,072 次 spdk blob 数据提交，尾页补读和 DMA 等待均为 0。一次 blob 提交的 IO 在下层仍可能按存储边界拆分。[无日志的存储计数器](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

fio 3.33 在同一挂载点的预写文件上，用相同的重叠偏移、长度和 QD1 重放六对写入，交替先测阻塞等待或用户态轮询。fio 数值取每轮自身分位数的中位数。[fio 配对结果](../../../tests/benchmarks/results/2026-11-22-append-latency/fio-completions.json)

| 完成方式 | P50 µs | P99 µs |
|---|---:|---:|
| fio Linux AIO，阻塞等待完成 | 462.8 | 741.4 |
| fio Linux AIO，用户态轮询完成 | 258.0 | 553.0 |
| CS 默认轮询，spdk blob 提交至回调 | 254 | 830 |

CS 后端中位数与轮询 fio 接近，P99 仍有差距。两者使用独立文件和不同的软件栈，这个差值无法直接归因给 SPDK。当前工作负载的准入、写者等待、DMA 和组页均在微秒量级。继续削减 CRC 或页复制，对单路 4 KiB 延迟的收益空间小于改善同步调用线程的唤醒。

## 复现

独立进程驱动、C++17 SDK 测量程序、内嵌基准清单和分析程序都在复现包中。调度和 fio 包还包含内核事件过滤方式、配对顺序及原始 fio JSON。[主测试复现包](../../../tests/benchmarks/results/2026-11-22-append-latency/reproduction.tar.gz) · [调度和 fio 复现包](../../../tests/benchmarks/results/2026-11-22-append-latency/diagnostic-reproduction.tar.gz)

从仓库根目录解包后，使用两种工具链分别编译驱动并运行独立进程对照。将 `GNU_LIB` 和 `LLVM_LIB` 指向各自 SDK 的安装库目录，`GNU_BUILD` 和 `LLVM_BUILD` 指向构建目录。

```sh
g++ -std=c++17 -O2 -I"$GNU_SDK/include" "$WORK/standalone-client.cc" \
  -L"$GNU_LIB" -Wl,-rpath,"$GNU_LIB" -lkytestore_client -o "$WORK/standalone-gnu"
clang++ -stdlib=libc++ -std=c++17 -O2 -I"$LLVM_SDK/include" "$WORK/standalone-client.cc" \
  -L"$LLVM_LIB" -Wl,-rpath,"$LLVM_LIB" -lkytestore_client -o "$WORK/standalone-llvm"
taskset -c 8-11 python3 "$WORK/standalone.py" "$WORK/process" "$GNU_BUILD" "$LLVM_BUILD" \
  "$WORK/standalone-gnu" "$WORK/standalone-llvm"
```

内嵌基准可直接打印同一请求两端的阶段。单生产者配合 `--client-sample-every 1` 会记录该笔的 Client 指标差值。若只观察每轮的中间一笔 Append 和 Read，可将 `--force-trace-every 17` 换为 `--force-trace-one`。

```sh
taskset -c 8-11 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$BUILD" --data-dir /data00/tmp --backend spdk-aio \
  --threads 1 --channels 1 --batch 1 --bytes 4096 --iterations 3072 \
  --sample-every 1 --client-sample-every 1 --force-trace-every 17 \
  --warmup 0 --trials 1 --output "$NEW_RESULT_DIR"
```

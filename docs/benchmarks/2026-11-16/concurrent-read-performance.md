# 同 Chunk 并发读与一写多读：隔离 A/B

本报告归档于 2026-11-16。各组参测版本、介质和原始数据见[当日性能记录](README.md)。

本轮针对最新业务模型：**单 Chunk 通常单路追加写，重点提高同 Chunk 多读能力，并确保 writer 等待 IO 时 reader 不等待整 Chunk 写锁。** 不继续优化多写竞争。

## 方案差异

- before：已经采用新 hash LocalKV、加速 CRC；Server 用同一 per-Chunk Photon mutex 串行化读和写。
- after：读不获取 writer mutex；读取先捕获已发布长度，并在任何历史页 IO yield 前复制需要的旧 tail。writer 保留旧 tail、等待已在途且尚未保护好的旧尾页读取结束，再覆盖物理尾页。等待方向是必要时 writer 等旧 reader，不是 reader 等 writer。
- tail snapshot 防止 writer 扩满/覆盖旧尾页后，reader 按旧长度验证时读到不一致页。失败/fence仍对外报错，不返回部分成功数据。
- 页格式、CRC算法、SDK协议、Photon owner、IO后端均不变。没有逐请求元数据同步，也没有新增持久化 ACK 保证。

## 正确性证据

独立 Release 全套 **12/12 通过**。`photon_read_snapshot_test.cc` 使用可控 GateFS，故意暂停 IO，而不是靠随机调度碰巧覆盖竞争：

1. 旧2048B tail被writer扩满后，暂停下一页写，旧范围reader必须在writer结束前返回正确数据。
2. writer正加载旧tail时，后到reader仍可先完成。
3. reader已在途读取旧tail时，writer在覆盖前等待其受保护；包含tail的读在历史页IO之前先pin tail。
4. 并发写失败/读校验失败会fence，旧reader不能绕过已生效fence，旧状态也不能回退新长度。
5. RPC层16连接读证明实际存在多个并发文件读取，而非只是内存接口不加锁。

性能 A/B 共72个运行，**1,020,000次请求全部成功，其中984,000读、36,000写，0冲突、0非预期错误**。读取逐字节验证内容，最终长度与成功追加数量一致。基准有限owner trace检查通过；实际CQ线程归属证据仍见 [专用审计](photon-owner-audit.md)。

## 方法与范围

同机三轮逐用例 AB / BA / AB，其他工程线程暂停编译/测试。Release GCC C++20，O_DIRECT + Photon epoll/native AIO；仍为同进程同owner的SDK/Server TCP loopback。宿主CPU/磁盘资源和缓存不可控，不是物理服务器极限测试。

每个用例一个全新Chunk，预写64KiB，每请求4096B，每连接1000请求：

| 用例 | 读范围 | IO形状/说明 |
|---|---|---|
| history | 固定offset=0 | 两个完整历史物理页；before/after相同 |
| tail | 固定offset=61440 | 一个完整历史页+96B热tail；无writer |
| one-writer | 1writer追加，1/8/32reader固定offset=0 | 历史页读形状不变；共2/9/33连接 |
| one-writer-tail | 1writer追加，1/8/32reader读当前客户端已知ACK长度之前的最后4096B | 动态offset；验证原始s前缀与a追加内容 |

动态tail场景前后访问策略相同，但调度时序会改变请求对应的尾页和缓存命中比例，**不是逐请求完全相同的物理IO轨迹**。因此纯读history与one-writer固定历史区更适合隔离并发机制收益；动态tail用于验证真实访问策略与数据一致性。

各连接是闭环、固定请求数，有限阶段内reader和writer完成时间可能不同。混合吞吐是所有请求/整个窗口时间，不是稳定饱和到无限时长的读写QPS。CPU含SDK、Server、CRC、内容验证和协程调度；100%=一核。RSS是进程生命周期峰值。

结果为三次中位数；p99/p999分别取每次运行百分位的中位数，不是合并直方图。单reader只有1000个样本，p999接近最大值，不能作为SLA。

复现：

```sh
tests/experiments/archive/run-reader-ab-bench.sh BEFORE_BUILD AFTER_BUILD OUTPUT_DIR
python3 tests/benchmarks/summarize.py OUTPUT_DIR/before
python3 tests/benchmarks/summarize.py OUTPUT_DIR/after
```

环境/二进制指纹和原始CSV位于 `tests/benchmarks/results/2026-11-16-read-ab/`。

## 纯读结果

| 读范围 | reader数 | 成功ops/s 前→后 | 倍数 | 读p99 ms 前→后 | 读p999 ms 前→后 |
|---|---:|---:|---:|---:|---:|
| history | 1 | 4,347 → 5,039 | 1.16× | 1.200 → 0.694 | 2.580 → 1.559 |
| history | 8 | 3,084 → 17,915 | 5.81× | 7.261 → 1.255 | 22.123 → 2.277 |
| history | 32 | 3,237 → 12,158 | 3.76× | 18.588 → 5.709 | 73.562 → 8.147 |
| tail | 1 | 8,572 → 9,142 | 1.07× | 0.886 → 0.489 | 1.511 → 1.067 |
| tail | 8 | 6,053 → 30,829 | 5.09× | 3.766 → 1.167 | 17.814 → 2.507 |
| tail | 32 | 6,830 → 30,293 | 4.44× | 11.130 → 3.320 | 31.976 → 5.129 |

## 一写多读结果

这里writer固定为1个，reader数不包含writer；吞吐列为读+写总成功请求。

| 读范围 | reader数 | 总成功ops/s 前→后 | 倍数 | 读p99 ms 前→后 | 读p999 ms 前→后 | 写p99 ms 前→后 |
|---|---:|---:|---:|---:|---:|---:|
| one-writer | 1 | 2,955 → 5,954 | 2.02× | 2.539 → 1.273 | 3.561 → 3.447 | 2.460 → 1.272 |
| one-writer | 8 | 2,873 → 11,039 | 3.84× | 8.675 → 1.954 | 16.903 → 2.747 | 8.500 → 1.177 |
| one-writer | 32 | 3,690 → 19,654 | 5.33× | 20.397 → 4.577 | 27.623 → 7.721 | 20.207 → 3.841 |
| one-writer-tail | 1 | 3,194 → 6,024 | 1.89× | 3.178 → 1.275 | 7.300 → 2.663 | 3.187 → 1.614 |
| one-writer-tail | 8 | 5,180 → 12,096 | 2.34× | 4.362 → 3.170 | 27.514 → 5.157 | 4.195 → 3.846 |
| one-writer-tail | 32 | 4,532 → 22,128 | 4.88× | 16.796 → 5.405 | 95.942 → 7.651 | 17.188 → 6.761 |

写p999和各次成功数量详见CSV。reader不持有整Chunk锁，writer不必等待完整历史区读完成；不过双方仍竞争同一磁盘和owner CPU，**不等待软件写锁不等于读延迟完全不受写IO影响**。

## CPU、内存与资源竞争

| 用例 | CPU% 前→后 | 峰值RSS KiB 前→后 |
|---|---:|---:|
| history, 8reader | 23.7 → 58.5 | 4,408 → 4,412 |
| history, 32reader | 28.0 → 58.2 | 6,200 → 6,460 |
| tail, 32reader | 38.7 → 82.4 | 6,196 → 6,460 |
| one-writer, 32reader | 29.4 → 70.3 | 6,456 → 6,716 |
| one-writer-tail, 32reader | 40.9 → 72.6 | 6,456 → 6,712 |

并发推进使owner从等待单个串行IO转为处理更多在途IO，CPU利用率上升不代表每请求更贵。数据仍不支持无限提高并发：

- 新history的32reader吞吐三轮为 **20.22k、12.16k、10.07k/s**，波动约2倍，中位数反而低于8reader。原始数据保留；不能把8或32断言为生产最优值。
- 新tail在8→32reader时吞吐基本持平，p99增大，提示需要控制在途IO和排队长度。
- 一写多读中CPU与磁盘提交/完成等待均存在竞争。某些混合用例的总吞吐高于纯读，不证明“写能提升读”，不同请求完成阶段、动态tail命中与云盘噪声都影响短测。
- OS自愿/非自愿context-switch已记录，但不是Photon fiber切换计数，不表示请求迁移到其他OS线程。未取得perf/ptrace采样，不能给出未经测量的精确热点百分比。

## 结论与下一步

本轮已验证两件独立的事：**确定性测试证明写IO挂起时旧范围reader能够先返回；真实SDK链路多读吞吐/延迟相对整Chunk串行模型明显改善。** 单Chunk单writer这一业务模型不需要为多writer竞争继续优化。

下一步应继续保持当前layout与无读写互斥的语义，测试受控IO深度/批量连续页IO、长期运行与大工作集、独立客户端进程；特别观察读p99/p999和writer推进，避免通过过量读并发把磁盘队列堆满。

# Tests

GitHub Actions runs storage tests directly on the hosted runner filesystem. The job frees space occupied by unused preinstalled toolchains and checks that at least 6 GiB remains below the production 90% write watermark before starting the tests. This leaves room for formatted SPDK AIO images and exercises device flushes on the native filesystem. Each process test keeps its image through its final readback and releases it before independent scenarios start. [CI workflow](../.github/workflows/ci.yml)

Set `KYTE_TEST_DATA` to an existing writable directory on the test disk. SPDK AIO requires a filesystem with direct I/O support.

| Directory | Purpose | Entry point |
|---|---|---|
| `ut/` | Deterministic unit and integration tests | `kytestore_ut` |
| `chaos/` | Injected faults, process crashes and recovery | The five independent targets below |
| `benchmarks/` | Repeatable performance measurements | `tests/benchmarks/run.py` |
| `experiments/` | Short-lived hardware, allocator and I/O studies | Build with `KYTE_BUILD_EXPERIMENTS=ON` |

With `KYTE_ENABLE_MYSQL=ON` and `KYTE_TEST_MYSQL_INTEGRATION=ON`, the UT suite exercises real transactions, schema migrations and multi-instance registration. [Metastore test configuration](../docs/publish/metastore.md) · [RootServer contract](../docs/publish/rootserver.md)

## Independent chaos suites

The acceptance records identify the seeds, binaries and byte-level checks for each campaign. [Writer takeover at target directory scale](chaos/results/2026-11-26-writer-takeover/acceptance.json) · [November 25 campaign](chaos/results/2026-11-25-sdk-and-cluster/acceptance.json) · [Audit findings](../docs/discussion/blob-stack-audit.md)

Build any target by name with `KYTE_ENABLE_FAULT_INJECTION=ON`. All five can be built with `BUILD_TESTING=OFF`. Use Clang and libc++. Enable Photon, SPDK and MySQL for the complete set. Each invocation takes a fresh evidence directory.

| Target | Exercised component and dependencies | Failure or recovery evidence |
|---|---|---|
| `sdk_chaos` | Public SDK, real transports, scripted loopback RS/MS/CS peers | Discovery loss, dropped Create and Append receipts, truncated read map, CRC corruption on one or both sources, per-SDK memory exhaustion and recovery, pending removal deadlines, invalid paginated names, and healthy-disk progress at RPC depth one and two while another disk stalls |
| `metaserver_chaos` | MS instances, transactional memory store and injected RS/CS Clients | Metadata decisions, operation receipts, lease takeover and UAW repair under dependency failures |
| `rootserver_chaos` | Three real RS processes on a shared private MySQL database | Concurrent membership histories, endpoint failover, database outages and recovery |
| `chunkserver_chaos` | One or more CS processes with private SPDK AIO images | Disk, memory and journal failures, process interruption, preserved healthy data and page repair |
| `cluster_chaos` | Separate public SDK clients, one RS, two MS processes sharing PostgreSQL by default and seven CS processes with private SPDK AIO images | Failover on the connected read disk, full data-path outage, independent and cold restarts, writer death during Append and after acknowledgement, an Append that times out with disk connections open, and takeover while an original disk stays offline |

```sh
cmake --build build-chaos --target sdk_chaos metaserver_chaos rootserver_chaos chunkserver_chaos cluster_chaos
build-chaos/sdk_chaos --output /tmp/kyte-sdk-run --seed 17001 --rounds 2 --trials 20 --require-fault-coverage
build-chaos/chunkserver_chaos --data-dir "$KYTE_TEST_DATA" \
  --output /tmp/kyte-cs-run --seed 17001 --rounds 1 --trials 3 --smoke-only
# Configure KYTE_TEST_MYSQL_USER, KYTE_TEST_MYSQL_PASSWORD, KYTE_TEST_MYSQL_HOST and KYTE_TEST_MYSQL_PORT.
build-chaos/cluster_chaos --data-dir "$KYTE_TEST_DATA" --output /tmp/kyte-cluster-run \
  --seed 17001 --rounds 3 --require-fault-coverage --scale-directory --default-chunk-boundary
```

The cluster runner creates a private database on the supplied PostgreSQL service (`KYTE_TEST_PG_USER` and optional `KYTE_TEST_PG_HOST/PORT/PASSWORD`). Pass `--backend mysql` for a MySQL run. Each CS has a private SPDK AIO image and node identity. Most rounds use 64 MiB images. Each full cluster round shuffles the registered faults. Three full cycles exercise every fault with replication, aligned EC and UAW EC. Increase `--rounds` for a longer run with fresh storage for each cluster. The SDK checks the exact content, ID, confirmed offsets and EOF from a fresh process after recovery. When a writer dies between submission and completion, the successor may retain an exact prefix of the offered suffix. Once the harness has seen the ACK, the full suffix must survive. A new append at the recovered offset and a final read of every Blob check that recovery can resume service. The manifest records seeds, observed receipts, binary hashes, layouts, faults and deferred APIs. Process logs identify the failing trial. The seed fixes input data and planned faults. Kernel scheduling determines which acknowledgements win a crash race.

The `single_disk_append_retry` trial stops the first required disk after opening a writer. The caller makes at least 256 alternating synchronous and asynchronous attempts on the unresolved handle, then exits. A successor checks the bytes adopted by MS, submits only the missing suffix and verifies the complete payload and a trailing marker from a fresh reader. The manifest records the actual retry count, elapsed time, adopted and retried bytes, and log bytes and warning lines for every process. Run `--fault single_disk_append_retry --rounds 1 --trials 3 --retry-storm-seconds 30` to hold the outage for 30 seconds per layout.

The SDK wire suite separately drives eight concurrent writers sharing one unreachable disk, checks that unrelated placement keeps accepting writes and counts actual payloads, probes and MS inspection requests. A second real-process check places four Blobs on the same seven-disk replica set. Three writers lose receipts, the fourth sees local rejections, and a read-only probe admits its explicit retry when the disk returns.

The transient-disk trial keeps the original writer open, stops a disk, requests an MS inspection over the wire, waits for the public mask to withdraw that slot and reads the acknowledged bytes. It restarts the same disk, verifies the original UID, then appends with the same handle. The takeover trial instead kills the writer and requires the old unit to disappear on disk after a successor acquires the lease. To exercise a return near the default grace boundary, use `--fault transient_disk --rounds 1 --trials 1 --return-delay-seconds 52`. Small test images use explicit MS unit reservations. With `--default-chunk-boundary`, the first cluster boots with production MS capacity defaults and 256 MiB images. A public SDK Append crosses the 64 MiB boundary, a fresh reader checks the entire Blob and MS must publish distinct groups for the two adjacent offsets.

The optional `--scale-directory` check populates a private database with 8,192 nodes and 131,072 disk rows. Three fresh instances of the production MS placement reader load all rows through a real RS and place a 14-unit group. One run disconnects the transport after the first page, requires an error with no published snapshot, then loads the entire directory using the same client. The manifest records the number of attempts and the wall time from restored access to publication. These counts correspond to 1 EiB of raw capacity at 16 disks of 8 TiB per host.

The namespace-reuse trial lists and renames aliases while a writer appends. It suspends a bound disk, removes the last name, binds the same name to a fresh ID and restarts one MS. After the disk returns, the old unit must be reclaimed and a fresh reader must see only the replacement bytes. The trial also deletes an active writer and checks that a later append fails. Run `--fault namespace_reuse --rounds 1 --trials 3` to cover all three layouts. The SDK completion plan lists the pending operations and their acceptance tests. [SDK completion plan](../docs/discussion/blob-sdk-completion.md)

## RootServer chaos

Configure with Clang, libc++, `-DKYTE_ENABLE_MYSQL=ON` and `-DKYTE_ENABLE_FAULT_INJECTION=ON`. Both modes start three RS processes and write their evidence into a new directory.

```sh
cmake --build build-chaos --target rootserver_chaos
# Use a test database server. Set KYTE_TEST_MYSQL_USER and its connection parameters.
build-chaos/rootserver_chaos --output /tmp/kyte-rs-run --seed 17001 --rounds 8
# Initialize a private MySQL 8.4 data directory. This run may kill and restart its own mysqld.
build-chaos/rootserver_chaos --mysqld /usr/sbin/mysqld --output /tmp/kyte-rs-crash \
  --seed 17002 --rounds 8 --duration-seconds 180
```

External MySQL runs create a randomly named database. A TCP forwarder can disconnect all RS connections to it. The private-daemon mode also switches the database to read-only and kills and restarts its own MySQL process. It sets the server default to READ UNCOMMITTED and checks that a concurrent RS lookup never sees an uncommitted session.

The runner snapshots its executables and checks operation histories against real-time precedence, reordered heartbeats, unique endpoint ownership and durable receipts. A native Client probe reports read and renewal counts per RS. Each run writes `summary.json`, `operations.jsonl` and per-process logs. The seed reproduces the generated inputs and fault choices. Thread interleavings may vary. [RootServer contract](../docs/publish/rootserver.md) · [Multi-instance acceptance record](chaos/results/2026-11-23-rootserver-membership/acceptance.json)

## MetaServer chaos

The in-process suite runs two MS instances over a serializable mock store and injectable RS and CS Clients. Each round races namespace updates and switches MS instances during replicated (1, 2, 3, 4, 5 and 8 copies) and aligned EC writes, UAW group rotation, writer takeover, durable barriers and garbage collection. The oracle reconstructs bytes using the published mappings and independent mock disks. The runner saves the seed, executable hash, per-site calls and hits, retries, recreated service pairs and checked bytes. A fixed seed replays the workload and fault streams. The two racing threads can acquire the store in either order. A separate policy oracle draws placements from the target-size directory and injects individual disk, node and correlated node-group losses. It checks the original voter count, recoverable stripe rank and eligibility masks against independently counted observations.

```sh
cmake --build build-chaos --target kytestore_ut metaserver_chaos
build-chaos/kytestore_ut --case metaserver_service
build-chaos/metaserver_chaos --output /tmp/kyte-ms-chaos --seed 17001 --rounds 4 --trials 30 --fault-ppm 50000
```

Configure the build with `KYTE_ENABLE_FAULT_INJECTION=ON`. Add `--require-fault-coverage` to require at least one observed failure at every registered site across the entire campaign. This suite runs without a database daemon, physical CS, SPDK or Photon. [MetaServer contract](../docs/publish/metaserver.md) · [Standalone acceptance record](chaos/results/2026-11-24-metaserver-control/acceptance.json)

## Other test suites

Build `metastore_bench` or run `python3 tests/benchmarks/metastore_bench.py --help` to compare durable catalog
transactions. Select MySQL, PostgreSQL or a private local RocksDB directory. Every measured trial verifies its
catalog, replay receipts, transactional rollback and read snapshots. [Setup, commands and results](../docs/benchmarks/metastore.md)

Run `build/kytestore_ut --filter metastore` for schema migration and both SQL driver contracts. Enable `-DKYTE_TEST_POSTGRES_INTEGRATION=ON` and set `KYTE_TEST_PG_USER` (plus optional port, password and host) to exercise the default PostgreSQL driver and the real multi-process Blob case. The MySQL case uses the
disposable database fixture and its `KYTE_TEST_MYSQL_*` settings. It checks savepoint rollback, stable reader
snapshots across a concurrent commit, connection loss and pool reuse. [Schema tests](ut/metastore_test.cc) · [MySQL tests](ut/mysql_metastore_test.cc)

开启 `KYTE_ENABLE_IO_ENGINE_EXPERIMENTS=ON` 后，单机 SDK 可通过独立 ChunkServer 进程对照三种存储引擎。每轮核对 Append 回执和 Read 数据，最后重启并再次读回。独立驱动支持指定绑核以及持续 4 KiB 场景。[实验方法与结果](../docs/benchmarks/storage-engines.md#chunk-io-engines)

```sh
python3 tests/benchmarks/run.py chunkserver --mode io-engines --trials 6 \
  --build-dir build-engines --data-dir "$KYTE_TEST_DATA" --output /tmp/kyte-io-engines
```

历史性能对照按测试日期、版本和实际后端查阅。[性能测试档案](../docs/benchmarks/README.md)

The MS performance suite uses the configured test MySQL server. The cluster performance suite returns **77 / UNSUPPORTED**. End-to-end fault tests use `cluster_chaos`.

修复的独立覆盖包括纯 EC 编解码 `ec_repair`、mock Client 与持久化目录 `chunk_repair`、两个 SPDK AIO 进程的 `replica_repair_process`。运行性能对照可使用统一入口，结果写入 `repair.json`。

```bash
python3 tests/benchmarks/run.py chunkserver --mode repair --backend spdk-aio \
  --build-dir build-release --data-dir "$KYTE_TEST_DATA" --output /tmp/repair-results \
  --trials 3 --repair-mib 128 --ec-shard-mib 8 --repair-io-mib-per-second 64
```

巡检性能对照使用 `--mode scrub`。同一进程交替启停巡检，同时运行 4 KiB SDK Read 与 Append，每轮校验写入数据和实际扫描页数。

```bash
python3 tests/benchmarks/run.py chunkserver --mode scrub --backend spdk-aio \
  --build-dir build-release --data-dir "$KYTE_TEST_DATA" --output /tmp/scrub-results --trials 3
```

`chunk_scrub` UT 检查扫描游标、Trim、丢失物理对象与跨窗口写序。修复混沌矩阵包含无人读取时的坏页发现、故障后自动重试、在线调速、三条并发供数连接共用预算，以及整块安装后的重启校验。
矩阵中的 `best_effort_trim` 用两个 SPDK AIO 进程模拟供数副本漏收 Trim，校验重建并重启后的每一个废弃页和保留字节，同时检查再次 Trim 稀疏区间后的磁盘用量。

可用生产二进制单独验证未封存坏页等待客户端 Seal、持续 GetInfo 时的扫描进度，以及供数端前台名额耗尽时的跨节点修复。每轮还会以 1 MiB/s 自动补齐一个 128 MiB 副本，持续超过 300 秒，随后重启并逐字节校验。单轮需预留约 7 分钟。

```bash
python3 tests/chaos/run.py chunkserver --scrub-only --build-dir build-release \
  --data-dir "$KYTE_TEST_DATA" --output /tmp/scrub-acceptance --rounds 1
```

## 构建与执行

启用 SPDK 的统一 UT 会运行 `chunk_tools_process`，使用两块独立的 AIO 测试盘验证在线检查、修复和离线检查。发布包另有两项独立验收，用调用方提供的临时目录创建测试数据。第一项依赖 Linux bubblewrap、C 编译器和 sha256sum。第二项使用非特权用户启动，通过 sudo 在私有挂载命名空间挂载新建的 32 MiB ext4 镜像，验证真实满盘和重启。

```sh
python3 tests/ut/run_release_bundle.py "$UNPACKED_RELEASE" "$SCRATCH_DIR"
tests/chaos/run-meta-enospc.sh "$UNPACKED_RELEASE/bin" "$SCRATCH_DIR"
```

基础 UT 不需要 Photon/SPDK：

```bash
cmake -S . -B build-ut -DCMAKE_BUILD_TYPE=Debug -DKYTE_BUILD_BENCHMARKS=OFF
cmake --build build-ut --target kytestore_ut -j4
build-ut/kytestore_ut --list
build-ut/kytestore_ut
build-ut/kytestore_ut --filter local_chunk
# CTest invokes one unit-test binary. The binary reports PASS or FAIL for each case.
ctest --test-dir build-ut --output-on-failure
```

完整单机测试需在配置中加入 `KYTE_ENABLE_PHOTON=ON`、`PHOTON_ROOT`、
`LIBAIO_LIBRARY`、`KYTE_ENABLE_SPDK=ON`、`SPDK_ROOT`，依赖见
[Photon](../docs/publish/build.md) 和 [SPDK](../docs/discussion/phase2-spdk.md)。
同一二进制包含纯 C 消费者、C++ SDK、ClientCore、RPC、文件、SPDK、恢复和管理接口回归。
配置与启动回归包含 `server_config`（优先级、错误拒绝、内存规划）、
`process_resources`（FD、CPU/NUMA 作用域恢复）、`startup_process`
（file/SPDK AIO 同参行为、只读检查、真实线程 affinity、在线准入上限及重启）。
代码组织约定见 [集中类型与协议](../docs/discussion/code-organization.md)。
元数据配额与恢复边界由 `metadata`、`metadata_recovery` 覆盖；SPDK 共享额度与初始化失败清理
并入 `spdk_scale` / `spdk_recovery_process`。`metadata_bench merge NEW_DIRECTORY RECORDS` 用有序元数据夹具测量生产快照构建，期间并行提交真实 journal 记录并逐一校验截止点和后缀。独立 `metadata_bench write|load DIRECTORY RECORDS`
用于将生成快照和恢复分成两个进程测量，避免创建阶段的 RSS 峰值污染恢复结果；它不创建物理 Chunk。
`--case NAME ARGS...` 是内部子进程角色接口；正常使用 `--filter` 自动创建隔离目录。

每个用例 fork/exec **同一个 UT 二进制**，避免 Photon owner、SPDK 全局初始化、断言终止
相互污染；目录 fixture 与输出日志分开。每例 180 秒超时，失败清理整个子进程组。
`BUILD/ut-results-PID/` 保留逐例日志和 CSV。`blob_sdk` 覆盖同步和异步的最终状态、拒绝受理及延后完成。
`ut/installed_consumer/` 通过独立的 `find_package(KyteStoreClient)` 验证纯 C 和 C++17 用户只链接 Blob SDK。
启用 Photon 时另用显式链接的内部 Chunk Client 验证单盘进程读写。

## 覆盖率门槛

目标是自有生产代码的 **行覆盖率 >=90%**，另外报告函数和分支覆盖率。
范围是完整 Photon+SPDK Debug 构建中 `src/`、`include/`、`tools/`；包括错误路径和命令行，
不按“难测试”删除业务文件。第三方库、测试、bench/chaos/experiment 源码不计入生产覆盖率。
未构建的物理硬件分支不代表已经运行过；NVMe 支持代码仍在分母内。

```bash
python3 -m venv .venv-test
.venv-test/bin/pip install -r tests/requirements.txt
# Configure a fresh full Photon/SPDK build with CC=gcc CXX=g++ and these options.
# -DCMAKE_BUILD_TYPE=Debug -DKYTE_ENABLE_COVERAGE=ON -DKYTE_ENABLE_FAULT_INJECTION=ON
python3 tests/ut/run_coverage.py --build-dir build-coverage \
  --output /tmp/kytestore-coverage-report --gcovr .venv-test/bin/gcovr
```

脚本清空该 build 的 gcda，**只跑 UT**，生成 HTML、JSON、文本、分支统计和二进制 SHA。
UT 失败或行覆盖率不足 90% 都返回非零。不要同时运行该 build 中其他程序，避免污染计数。
故障注入 UT 使用固定故障矩阵，混沌运行不计入此验收。

## 性能

主性能与集成验收使用 **SPDK AIO + 实际存储挂载点上的独立镜像**。统一驱动在 SPDK 构建下默认
选择 `spdk-aio`，并要求显式指定 `--data-dir`，避免把临时目录所在盘误当作目标盘。单机 CS 基准要求启用 SPDK。
malloc 后端需显式选择，主要用于快速 UT、隔离 CPU/内存与调度成本的实验，其结果不作为实际存储性能验收。

```bash
# Release build with coverage and fault injection disabled. Benchmarks are built by default.
python3 tests/benchmarks/run.py chunkserver --build-dir build-release \
  --backend spdk-aio --data-dir "$KYTE_TEST_DATA" \
  --mode chunks --channels 8 --threads 8 --bytes 65536 --iterations 128 \
  --warmup 1 --trials 5 --output /tmp/kytestore-aio-bench
# Create data-dir first. Auto mode exercises append aggregation on the same Chunk.
# When running chunkserver_bench directly, pass --backend spdk-aio and a new, empty --directory.
# Select --backend spdk-malloc for an in-memory experiment.
```

统一驱动覆盖 SDK → C Client → RPC → ChunkFS → spdk blob → SPDK AIO（或实验用 malloc bdev）。
同一参数集串行执行，预热不计入结果；逐次校验读取内容和自动追加 offset，记录
吞吐、P50/P99、CPU、RSS、RPC 数、DMA/IO 计数、Busy 重试、二进制/Client SHA、构建环境。
数据路径使用易失生命周期 fixture，不代表 journal/flush 性能或持久化 ACK。
`chunkserver_mixed_bench` 当前保留为 malloc 上的 64 MiB 与 4 KiB 混合读取隔离实验，不作为实际存储验收；
其他专用性能驱动仍可独立运行，并须标明实际后端。
框架拒绝带 coverage 或 fault injection 的构建，避免混入仪表开销。

AIO 基准只接受新的空目录，使用 `O_EXCL` 创建 `device.img`，预分配实际空间，镜像上限 8 GiB；
不会打开已有镜像或裸盘。初始化后检查 SPDK 实际持有的镜像 fd 必须带 `O_DIRECT`，拒绝缓冲 IO 回退。
镜像创建、预分配、Blobstore 格式化和 Chunk 创建在计时区外；首次写入的 ext4 extent 转换等仍可能在计时区内。
统一驱动每轮清理自己创建的临时目录，原始日志、指标和结果保留在 output。AIO 仍经过文件系统/内核，
不等同于 SPDK NVMe 直通；O_DIRECT 也不能排除宿主机或设备缓存。

### 本地盘 fio 与快照对照

fio 使用指定挂载点上的独占普通文件，预分配并实际写满后串行执行，记录每种 IO 大小的总延迟分位数、IOPS 和带宽。快照对照复用同一 Release 服务与 C Client，验证读回内容，可分别观察有生命周期变更、纯数据读写以及将元数据移到另一个文件系统时的表现。两个程序应分时运行。[盘基线](benchmarks/fio_baseline.py) · [快照对照](experiments/chunk_meta_checkpoint.py)

```bash
taskset -c 20 python3 tests/benchmarks/fio_baseline.py \
  --data-dir "$KYTE_TEST_DATA" --output /tmp/kyte-fio-results
taskset -c 16-19 python3 tests/experiments/chunk_meta_checkpoint.py \
  --server build-release/kytestore_chunkserver --client-lib build-release/libkytestore_client.so \
  --data-dir "$KYTE_TEST_DATA" --separate-meta-dir /tmp \
  --client-cpus 20 21 22 23 --rounds 4 --seconds 10 --fio-control --output /tmp/kyte-snapshot-results
```

## 故障注入与混沌

```bash
# Use a dedicated build with -DKYTE_ENABLE_FAULT_INJECTION=ON, typically in Release mode.
python3 tests/chaos/run.py chunkserver --build-dir build-chaos \
  --backend spdk-aio --data-dir "$KYTE_TEST_DATA" \
  --seed 17010 --trials 100 --rounds 3 --output /tmp/kytestore-chaos
# Select --backend file only for the in-process filesystem fixture.
python3 tests/chaos/crash.py --server build-chaos/kytestore_chunkserver \
  --seed 17020 --trials 24 --output /tmp/kytestore-crash
```

`KYTE_FAULT_RETURN("site.name")` 在关键函数模拟错误返回，普通构建完全编译掉。
`kytestore::fault::Configure(seed, rules)` 设置站点、百万分比概率、跳过次数、最大命中数和
明确错误码；`Snapshot()` 记录调用/命中数，`Reset()` 关闭注入。规则先验证再整体替换；
并发调用计数受锁保护。相同二进制、种子和每站点调用顺序可复现；多线程调度不保证仅凭
种子逐条复现，因此必须保留命中记录、操作 trace 和二进制 SHA。

站点包含 `memory.pages`、`meta.put`、`file.{create,sync_created,sync_data,read,write,write_complete,seal,delete,trim}`、
`journal.{write,sync}`、`chunk_meta_checkpoint.{begin,finish}`、
`spdk.{acquire,create,read,write,write_complete,delete,delete_flush,trim}` 和副本修复站点。
`write_complete` 在真实写入完成之后返回错误，`journal.sync` 在写入后、sync 前失败，
`spdk.delete_flush` 模拟物理删除已完成而屏障未完成。这些用例核对部分副作用、盘级隔离和后台重试。错误矩阵 UT 同时覆盖 file 和 SPDK malloc。

`spdk.handle_open_delay` 和 `spdk.handle_close_delay` 在故障构建中让出 owner 协程，用于验证同一冷句柄的等待和 LRU 回收。
`target_binding` 用同一节点的两块 SPDK AIO 盘创建相同 Chunk 和 EOF。它验证未绑定连接被拒绝、过期地址不会写错盘、正确盘换端口重启后重新解析地址，以及回包丢失后的实际字节。[双盘用例](chaos/target_binding.py)
SPDK AIO 混沌套件中的 `independent_creates` 扣住两个原生完成事件，验证旁路创建、过载返回和强杀恢复。
`concurrent_creates` 按连接数分批提交不同 ID，逐笔核验重启后的状态、容量和 chunk_journal_sn，并读回样本数据。
`pending_delete_reclaim` 让物理删除跨重启持续失败，检查健康对象、同 ID 复用、后台回收指标及 journal 字节。
`queued_read_deadline` 在深度 1 扣住一次 AIO 完成，检查四个断连读释放名额、仍在线的读收到 DeadlineExceeded、请求 DMA 只由已提交 IO 持有，并在强杀后逐 Chunk 核对字节。
单独复现万级创建与强杀恢复可使用 Release 构建。该用例在指定的临时目录预分配
`(Blob 数 + 16) MiB` 的专用镜像，成功后自动清理。

```bash
python3 tests/chaos/run.py chunkserver --build-dir build-release --backend spdk-aio \
  --data-dir "$KYTE_TEST_DATA" --create-scale 10000 1024 64 128 --rounds 1 --output /tmp/kyte-create-scale
```

默认混沌入口现为 **真实 SPDK AIO 镜像 + 独立服务进程**。`chunkserver_chaos --serve` 复用生产
ChunkServerHost，测试规则先禁用，准备基准数据后由控制文件启用。C++ shim 仅链接进 chaos 二进制：
`aio.submit_error` 在目标镜像的 io_submit 返回错误；`aio.hang` 接受请求但不提交完成事件，真实 SPDK
callback 和 DMA 因而保持在途。`aio.flush_delay` 在原 owner 上扣住已成功的目标镜像 flush CQE，其他 CQE 继续交付。
测试 shim 同时拒绝对目标镜像调用同步 fsync，并分别注入 flush 提交及完成错误。
普通服务没有这些 linker wrappers。网络站点 `rpc.receive_error/send_error` 中断实际 socket；另验证坏头、
坏 body 和坏 CRC 均不修改存储。`memory.budget` 突然收紧实际受管分配预算，`memory.dma` 注入分配失败。
这些是受控故障，不是 NVMe 硬件挂起、内核 OOM-kill 或断电试验。

每轮包含固定回归、100% 命中的站点矩阵、10%/35%/80% 概率试验、六种请求/生命周期时机的 SIGKILL、
8 worker/16 Chunk 并发混合故障、owner CPU 竞争、延迟 flush，以及分别挂住 Append、Read 的完成事件。
同盘重启用例还覆盖无故障并发读写、删除后显式重建同一 ID，以及已确认的 Seal 日志整条缺失后依据 footer 恢复。

每轮还用两个独立进程测试副本修复。目标盘同时服务普通 Append 和 Read。加 `--replica-faults-only` 可单跑这一组，需要同一构建下的 `chunkserver_chaos`、`kytestore_ut` 和 `libkytestore_client.so`。每轮运行固定边界、`--trials` 笔概率试验，以及 4 至 32 次在同一进程中连续进行的隔离和替换。每轮的 `results.json` 记录实际故障点、命中位置、RPC 回执和重启后选中的物理实例。失败时保留现场镜像和日志。[副本混沌用例](chaos/replica_faults.py)

| 故障时机 | 必须验证的结果 |
|---|---|
| 页修复的窗口分配失败，或写入已完成后设备报 EIO | 使用独立输入逐页核对已写窗口及未触及范围。设备故障隔离旧实例，整块修复后重新读回数据。 |
| 封存副本的坏页范围与健康页相邻 | 在停机的 SPDK AIO 镜像中翻转连续三页的 CRC，经前台 Read 记录损坏。混入健康页的修复请求须整笔拒绝；先修中间页，再修两侧，按页比对重启后的数据和写入序号。 |
| 源端回复中途断连，或暂存数据改变后重新生成有效页 CRC | 未校验的整块副本不能发布。原实例或空目标的可见状态保持正确，故障解除后可重新执行。 |
| 携带实例 UID 的 Seal、Quarantine、Install、Replace 的 journal 写入、同步或内存发布失败 | 核对盘级隔离、强杀重启后可见的阶段、健康状态、UID、EOF、读边界和内容。在提交前后暂停期间验证其他 Chunk 的写入回执及读回。 |
| 旧 spdk blob 已经删除，设备 flush 失败 | 进程内重试屏障，定位记录数收敛到活跃对象数。同 ID 在本进程可以重建，重启后读取新内容。 |
| 复用刚删除的 ID，Create 的 journal 写入或同步失败 | 重启前对旧墓碑、健康 Chunk 和缺失 ID 的 Delete 均返回 JournalUnavailable。重启后只按已落下的 Create 选择物理对象，再次强杀后核对写入内容及旁路数据。 |
| EC(6,3) 重建途中一个源分片读超时 | 七个独立分片中先取六个。只隔离报错分片，失败的安装保持不可见。重试使用剩余六片，在正常运行和重启后按独立编码结果核对目标数据或校验分片。 |

另有一个校验上层拓扑契约的 Release 实验。如果给出的六份输入混入不同代的数据，程序会把任何“返回成功但字节错误”报告为失败并保留镜像。[EC 数据版本实验](experiments/ec_repair_authority.py)

容量与定位写场景同时创建厚、薄 spdk blob，核对跨容量后覆盖、逐字节间隙、已占用的旧 footer 位置和更改默认配置后的重启结果。独立字节模型检查未触及区域、损坏边界页及并发读。故障场景包含真实耗尽设备空间、释放后重试，以及 spdk blob 扩容同步失败后立即 Seal。
独立数据 oracle 比对每次成功
Read 和重启后的可读前缀；健康的 Sealed 见证 Chunk 必须保持可读，不能把 Broken 当成通过。
输出保留启动命令、seed、计划、逐次命中、预期字节及 SHA256、metrics、恢复状态、ACK 丢失字节和二进制 SHA。
每个镜像在指定 data-dir 的新临时目录独占创建并检查实际 O_DIRECT fd；非预期失败保留镜像。
通过的轮次清理自建镜像，保留日志、独立预期数据和指标。存在可用性缺口、断言失败或进程退出状态异常时，另保留现场镜像。
`results.json` 区分 `passed`、`failed`、`availability_gaps`；后两者均退出非零。
停止测试使用仓库的 pidfd 停止命令，分别核对挂起请求与另一条连接的断开、迟到回调正常排空、超期强杀及旧进程退出状态，随后重开原盘并追加。
慢 flush 分别覆盖 Seal 和首次写标记，检查冷 Chunk 非尾页读取、管理请求、目标状态可见性、响应时机及重启。
写锁和 IO 槽各自覆盖排队超时、断连和原 offset 重试。追加错误覆盖真实提交拒绝和写完成后报错两种情形。
逐轮证据包括停机耗时、进程退出状态、重启读回，以及较早的写失败隔离对照。[统一断连与有界停机](chaos/results/2026-11-18-shutdown/summary.json) [原生异步 flush 与写失败隔离](chaos/results/2026-11-18-native-flush/README.md)

随机错误驱动每轮重新加载 `chunk_meta_checkpoint`、journal 和物理文件，检查返回码、预算归还、Broken/Deleted
状态和可读取的已尝试数据前缀。`crash.py` 随机在请求头、部分 body、发送后、ACK 后 SIGKILL，
并随机损坏 Writable 尾页或 Sealed footer；验证 CRC、回滚标记、Broken 及恢复后继续追加。
它记录 ACK 数据未恢复的字节数，遵守当前 best-effort 恢复契约，不把 ACK 当成掉电持久化保证。

## 实验与历史结果

```bash
# -DKYTE_BUILD_EXPERIMENTS=ON
build-release/crc_bench hardware 1048576 512
build-release/crc_bench portable 1048576 512
```

原位覆盖实验在新建的 SPDK AIO 镜像中定点修改同一 spdk blob，重启 ChunkServer 后通过 RPC 验证全部字节。默认用例包括两次页提交之间强杀。`--mode aligned` 从用户逻辑 4 KiB 对齐地址开始写。`--mode byte-offset` 覆盖任意字节起点、边界旧页 CRC 错误、跨 EOF 扩展和校验零数据填充间隙。[运行命令](../docs/discussion/chunk-pwrite.md#historical-spdk-aio-overwrite-experiment) [强杀及读回记录](experiments/results/2026-11-18-blob-overwrite.json) [对齐对照](experiments/results/2026-11-18-aligned-pwrite.json) [字节寻址实验](experiments/results/2026-11-18-byte-pwrite.json)

`benchmarks/results/` 保留逐轮性能记录。公开副本统一了开发机路径、测试机名称和归档成员的属主信息。发生变化的产物可用[公开证据摘要](public-evidence.json)核对原件和公开副本各自的 SHA-256。
`experiments/archive/` 是历史 A/B 脚本，需要对应时期冻结的二进制；新实验使用上面的当前入口。
临时实验成熟后再提升为 benchmark 或确定性 UT，性能阈值不混入正确性 UT。

本轮完整验证与行/分支覆盖率数字见 [2026-11-17 验证记录](ut/results/2026-11-17/README.md)。


Client 计时与队列回归：`kytestore_ut --filter client_metrics` 验证排队、聚合、采样、预算拒绝、
分配失败、阶段延迟和 C/SDK 导出；`--filter io_metrics` 验证真实 SPDK DMA 池耗尽、回调和恢复
分离、writer wait。`photon_read_snapshot` 验证 tail wait，包括失败清理。
设置 `KYTESTORE_TEST_PROMETHEUS` 后，`metrics_process` 会同时验证服务端 Remote Write、
服务端 HTTP OpenMetrics 与 SDK 通过应用 exporter 暴露的 OpenMetrics 能被真实 Prometheus 查询。
`chunkserver_bench --client-sample-every 0|1|64` 与服务端 `--sample-every` 独立控制；
`--metrics-output` 包含 Client 请求/组阶段和队列高水位。
多轮证据和复现方法见 [Client 性能报告](../docs/benchmarks/observability.md#client-metrics-performance)。

### MetaServer placement

Run `kytestore_ut --filter metaserver_placement` to test selection independently of MySQL and service processes. The case checks deterministic slot order, distribution across unequal disk counts, node isolation, capacity eligibility, pagination, single-flight refresh and lease expiry. Run `kytestore_ut --filter metaserver_service` to check candidate persistence and replay with injected clients. [Policy tests](ut/metaserver_placement_test.cc)

### Local MetaServer performance

Build with MySQL enabled and supply the disposable test service credentials described below. Each trial provisions and drops a private database. Two MS service instances have independent connection pools. RS and CS responses are fixtures. Test `create`, `open_read`, `work` (claim plus durable receipt), `poll` (empty queue) or `mixed` (50% opens, 25% creates, 25% completed jobs). The runner records the MySQL configuration, benchmark binary hash, operation latency, throughput, retries and server-wide InnoDB lock and SQL COMMIT counters. Use a dedicated MySQL instance when interpreting the counters. Use `--id-range 64 16` to cross frequent reservations. The CSV includes the number and p99 latency of creations receiving the first ID of a range in the fresh namespace. [MS benchmark results](../docs/benchmarks/metaserver.md#schema11-lock-optimization)

```sh
cmake --build build --target metaserver_mysql_bench
build/metaserver_bench --build-dir build --workload mixed --threads 32 \
  --iterations 1024 --warmup 1 --trials 3 --output /tmp/kyte-ms-mixed
```

### MySQL transaction and recovery tests

File-backed CS tests enforce the configured write watermark. The unified runner puts per-case directories under `<build>/ut-results-<pid>`. Some process fixtures use `TMPDIR` or `KYTE_TEST_DATA`. Use a test filesystem whose utilization is below the stop-writing threshold for those paths when running the full suite.

With Photon, SPDK and MySQL integration enabled, run `kytestore_ut --filter blob_cluster` against a disposable test MySQL service. The fixture starts RS, MS and 16 ChunkServer processes with private SPDK AIO images and 15 distinct node identities. Two disk processes share a node identity. The fixture starts Blob and Chunk allocation at 2³⁴ after the first empty Blob, exercises 64-bit IDs across MySQL, the SDK and CS, and verifies that all 14 UAW slots use different nodes. It compares replication with 1, 2, 3, 4 and 5 copies, AW (3+1 and 8+3) and UAW (4+2, 5+2 and 8+3) against the original Blob bytes. It suspends disks up to and beyond the decoding threshold, interrupts group creation, kills a writer and replaces its MS coordinator. It also quarantines a sealed disk unit in each mode and verifies the recovered bytes and replacement UID through MS. [Cluster fixture](ut/run_blob_cluster.py) · [SDK workload](ut/blob_cluster_test.cc)

With `KYTE_ENABLE_MYSQL=ON` and `KYTE_TEST_MYSQL_INTEGRATION=ON`, the normal UT suite runs `mysql_metastore` and `mysql_ms` against a private database on the configured test server. Two MS instances exercise the same catalog, writer, repair and UAW contracts used by the in-memory suite. The discovery case starts network MS and RS hosts for two clusters sharing the same tables. It checks identical disk and name registrations, a namespace distinct from the RS cluster ID, endpoint reuse by a foreign namespace, SDK catalog failover, and namespace-checked CS heartbeats. A TCP relay discards real COMMIT replies independently during Blob creation and UAW successor publication, then disconnects a partially written transaction. A fresh MS must read the original committed receipt before replay. The test also checks bounded logs, recovery on the same pool, schema loss and a misplaced checksummed row.

For lock timeouts, primary demotion, unsafe flush settings and a database process crash, supply a MySQL 8.4 daemon binary. The runner creates and removes its own data directory under `TMPDIR`. These daemon-wide faults run only on its privately owned process.

```sh
python3 tests/ut/run_mysql_ms.py build/kytestore_ut --managed-mysqld /path/to/mysqld
```

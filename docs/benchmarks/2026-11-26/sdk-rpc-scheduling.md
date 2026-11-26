# SDK read scheduling with a stalled disk

Four outstanding reads to one stalled disk previously occupied all four shared request workers. This experiment measures when a separate healthy disk receives a fifth asynchronous PRead from the same SDK.

## Method

One SDK opened independent read handles, warmed two disk connections, and read verified 4 KiB values over loopback TCP. Scripted CS peers served the data. The slow peer held its first response for 120 ms. Additional reads for that disk shared the same connection. The healthy peer recorded request arrival. The application recorded submission return and callback completion against the same monotonic clock. Ten rounds rotated through zero, three and four held reads. In the four-read case, a separate handle also issued a synchronous control read after the asynchronous submission.

Both runs used Linux 5.15.120 on an Intel Xeon Platinum 8582C, with CPUs 0–31 available, no thread pinning, Clang 16, libc++ and a Release build. The previous implementation used a dedicated I/O thread per disk and native waiting in the coordinator. The pooled implementation used its defaults of two I/O threads and 64 in-flight CS operations. These peers exercise scheduling, framing and TCP. They perform no disk I/O.

| Working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51` | Time on 2026-11-26 (UTC+8) | SDK shared library SHA-256 | Chunk Client shared library SHA-256 |
|---|---|---|---|
| Previous Blob path | 12:11:23–12:11:25 | `9db930d765a73a1c60b45b552e3c208b7562407e783b5cb93fa6e6353529e62d` | `db3ebe79c6c390bdacd3846cb152c51360b617e9569ee56986c2ae9bba4cd9db` |
| Pooled network and coroutine waits | 12:39:24–12:39:26 | `0d283f4453037ebf95b517f3292ebac146edd053920e3c168600d649c26166ed` | `7df06d0e8057c327c4a1796e2a8f9d3a7efa29f754c6959912d6c9ff4c6ea275` |

## Median elapsed microseconds from healthy submission

| Held reads | Previous submit return | Pooled submit return | Previous peer arrival | Pooled peer arrival | Previous callback | Pooled callback |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 4.5 | 8.5 | 361.5 | 452.5 | 578.5 | 781.0 |
| 3 | 2.5 | 8.0 | 404.0 | 396.5 | 586.5 | 634.5 |
| 4 | 3.0 | 8.5 | 120,910.5 | 602.5 | 121,212.5 | 866.5 |

With all four reads outstanding, the healthy peer received the request before the stalled peer was released in every pooled round. With no held reads the median callback was 202.5 µs slower in this sample. Ten observations on a shared host measure this scheduling case only. [All 60 observations](../../../tests/experiments/results/2026-11-26-sdk-rpc-scheduling.csv)

The `slow_disk_isolation` regression in `sdk_chaos` uses one physical network thread. At an RPC limit of two, it requires the healthy read to finish while the slow peer is still held. At a limit of one, it verifies that the second disk waits and then completes. Both paths check returned bytes and peak slot usage. Run the following command from a fault-enabled build. [Regression fixture](../../../tests/chaos/sdk_chaos.cc)

```sh
./sdk_chaos --output /tmp/kyte-sdk-isolation --seed 17001 --rounds 2 --trials 18 --require-fault-coverage
```

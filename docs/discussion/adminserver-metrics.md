# AdminServer and standard metrics reporting

Update Date: 2026-11-17. Status: The first version on the ChunkServer side has been implemented. The AdminServer and accompanying monitoring deployment are pending. For details on usage methods, actual boundaries, and new cycle summary logs, see [ChunkServer metrics](chunkserver-metrics.md). This document implements node active reporting, default aggregation every 30 seconds, as well as the requirement for users to connect their own Prometheus.

## Protocol selection

The active reporting uses **Prometheus Remote Write**. The messages sent to the AdminServer and those sent to the user's receiving end use the same message and sender. The only difference lies in the target URL, authentication, and TLS configuration. No additional Kyte private message shell is added. The previously discussed `MetricFamily + private node metadata envelope` is no longer used as the upload protocol.

The first version adopted the already released Remote Write 1.0: HTTP POST, standard Protobuf `WriteRequest`, Snappy block compression, as well as the required Content-Type, Content-Encoding, User-Agent, and version request headers. The request body cannot be replaced with gzip, Snappy framed format, or OpenMetrics text. As of this verification, Remote Write 2.0 is still marked as Experimental. Here, we have chosen the already released public standard without introducing internal legacy protocol compatibility branches. [1.0 Specification](https://prometheus.io/docs/specs/prw/remote_write_spec/), [2.0 Status](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/).

`/metrics` provides a standard OpenMetrics scraping interface, serving the existing pull data collection methods of users. Both exports share the same metric definitions and aggregation states, eliminating the need to maintain two separate business tracking systems. The OpenMetrics text format is not compatible with Prometheus's standard POST upload format.[Format Description for Data Capture](https://prometheus.io/docs/instrumenting/exposition_formats/).

## Data flow and deployment

| Mode | Metrics data flow | Target address |
|---|---|---|
| Deployment with the system | ChunkServer → Standard request forwarding to AdminServer → Complementary Prometheus | AdminServer `/api/v1/write` |
| Users already have a receiving end | ChunkServer → User's Prometheus / Remote Write receiving service | User-configured complete Remote Write URL |
| Users adopt scraping | User Prometheus → Fetch ChunkServer `/metrics` | Node exporter address |

This is an adjustment to the previous approach of "AdminServer caching the latest values, then Prometheus capturing them": the default push mechanism is changed to forwarding standard requests, with Prometheus receiving and persisting the original sampling time points. AdminServer does not create a TSDB, nor does it re-time the received data as new samples for export. Grafana uses PromQL to query Prometheus.

AdminServer, Prometheus, and Grafana can be launched with a single installation package or deployment orchestration, but they maintain independent processes, resource limitations, and data directories. AdminServer provides an operation and maintenance page and an entry point for Grafana. Node registration, heartbeat, and configuration management are handled through independent control interfaces and cannot be integrated into the private envelope of Remote Write.

Prometheus self-built instances must explicitly enable `--web.enable-remote-write-receiver`, and the receiving path is `/api/v1/write`. Any Prometheus Web address cannot be used as the push endpoint. The complete URL of the external receiving endpoint can override the default address derived from AdminServer, and it supports independent authentication and TLS configuration. In the first version, only one active reporting destination is configured to avoid excessive resource usage due to multiple destination retries. [Receiving end description](https://prometheus.io/docs/prometheus/latest/querying/api/#remote-write-receiver).

The forwarding of AdminServer must retain the upstream status: only when the backend receives a successful response will a success be returned to the node. Connection failures, timeouts, or backpressure will result in identifiable failures. There are upper limits on forwarding buffering, concurrency, and request size, and the notion of "entering the memory queue" is not equivalent to Prometheus having received the request. The upload protocol and Grafana entry do not rely on the private format of the node control API.

## Aggregation and hot-path behavior

| Metric type | Local update | Default output every 30 seconds |
|---|---|---|
| Counter | Precise cumulative number of requests, bytes, and errors | Cumulative values. Not cleared after sending |
| Histogram | Update fixed buckets, counts, and sums for each observation. | Accumulate buckets/counts/sums. Use the same bucket boundaries across nodes. |
| Gauge | Current values. Sample at a fixed frequency when interval statistics are required. | Current values, as well as clearly named interval averages/maximum values. |

Downsampling reduces the reporting frequency and number of dimensions. Every request still contributes to the counters. The backend computes latency percentiles from histograms. Averaging per-node P99 values would give a different result. Cumulative counters can reset on process restart, and reports include the process start time.

RPC/ChunkFS/SPDK hot paths only update the pre-allocated local counts and buckets for the owner. The owner publishes bounded snapshots. Background threads encode, compress, and send from snapshots, adhering to helper CPU binding, and do not call the owner's exclusive getters across threads. Snapshots, Protobuf/Snappy buffers, HTTP buffers, and queues are all included in a unified budget, and external libraries that are not billed and need to be explicitly reserved. It is not possible to send HTTP after IO completion, nor can business IO be blocked due to monitoring of receiver failures.

Tags use bounded dimensions, such as cluster, node, server role, operation, and fixed error categories. Chunk ID, request ID, offset, and dynamic error texts do not fall under tags. During startup, the maximum sequence number, tag length, batch size, and queue budget are verified. The default time interval is 30 seconds. Each node adopts staggered initial phases to reduce concentrated reporting.

## Delivery and failure handling

The sender implements standard tag verification, millisecond timestamps, chronological order within the same sequence, status code handling, backoff retries, and a stale marker when exiting a known sequence. Retries preserve the original sampling time and value, and do not create new samples. For network failures and 5xx status codes, backoff retries are performed. For 429 errors, retries are based on backpressure. For other 4xx errors, the specific reason is recorded, and retry attempts are stopped. These behaviors must be verified through protocol tests with the receiver. Claims of full compliance cannot be made based solely on Protobuf decodable data. [Protocol semantics.](https://prometheus.io/docs/specs/prw/remote_write_spec/).

The first version of monitoring uses bounded memory queues, without increasing the monitoring WAL. When the queue is full, new sampling times are skipped, and requests queued for retry are retained. The counter continues to accumulate. The number of skips, the number of queue bytes, the number of retries, and the most recent successful time are explicitly recorded. Therefore, it allows for long-term interruptions that may lead to a decrease in resolution, and process exceptions that may result in the loss of monitored data. No lossless telemetry is guaranteed. This is a trade-off between resources and reliability, and it does not affect the return semantics of Chunk data writes.

Unexpected exit prevents the transmission of the stale marker. The push mode will not automatically obtain node-level scrape `up`. Health is determined by combining node heartbeat, sampling time, and missing sequence alerts. It cannot be assumed that all ChunkServer are functioning normally just because the AdminServer or Prometheus is accessible. When clock retraction occurs, sampling in reverse order of the same sequence must be avoided. New sampling should be paused, and an exception should be reported.

Prometheus officially focuses on Remote Write as a mechanism for data transfer between collectors, and indicates that Prometheus's own Remote Write receiver is suitable for specific low-traffic scenarios. Therefore, the built-in backend Reporter is the recommended choice for active reporting, rather than direct application integration being the official preferred method. For large-scale scenarios, the `/metrics` + user collector approach is retained, with collectors sending data to the appropriate backend via Remote Write. The capacity limit requires actual testing. [Protocol positioning.](https://prometheus.io/docs/specs/prw/remote_write_spec/), [Scope of application for the receiver.](https://prometheus.io/docs/prometheus/latest/querying/api/#remote-write-receiver).

## Implementation order and acceptance criteria

According to the latest agreement, the ChunkServer side is delivered first: standard senders, configurable cycles, summary logs for the same cycle, and local capture. The independent AdminServer will be implemented later. The following cross-service capabilities are still part of the acceptance plan for the complete monitoring phase.

1. We have established a parallel module for `adminserver`, an HTTP operation management entry point, and a standard reporting mechanism. Additionally, we have implemented Prometheus/Grafana for deployment and provisioning purposes. Real-time verification, PromQL queries, and dashboard visualizations are also available.
2. Establish shared `MetricsRegistry`, `MetricsSnapshot`, `MetricsReporter`, and `PrometheusRemoteWriteClient`. Business types are managed centrally, and code is generated using standard protocol and schema specifications. Do not use anonymous namespaces. Do not pass metrics dependencies to the user's Client.so.
3. Metrics such as hierarchical latency, error/rejection reasons, memory/spatial resources, and journal/`chunk_meta_checkpoint` for accessing ChunkServer. Simultaneously providing `/metrics` exports for shared aggregated data, and further distributing it to other Servers.
4. By using the same transmitter to connect directly to Prometheus and through the AdminServer, we can verify values such as counter rates, histograms, node tags, reset options after restarts, sequence exits, and original sampling times. Cases like timeout errors, 429 errors, 5xx errors, invalid requests, receiver-side disconnection, and OOM situations are also tested. It’s important to note that failed verification processes won’t cause any IO delays or exceed the monitoring budget.
5. It is also possible for Prometheus to work with users who do not enable the receiver in pull mode. The same target is avoided to prevent duplicate collection. The throughput/backlog is measured in sequence of multiple nodes, and the CPU, memory, throughput, and P99 are compared when the observation is turned off and on.

After completing the cross-service integration and performance verification, mark the entire phase as completed. The first version of ChunkServer does not indicate that the AdminServer or the complete observability phase is completed. The historical UT coverage or SPDK benchmarks will not be used as the verification results for the new module.

# Use the Java Blob SDK

The `io.kytestore` package runs on Java 17 or later on Linux. JNI calls the public Blob C ABI. Build the SDK with a JDK that includes `javac`, `jar` and Linux JNI headers. Maven is optional.

## Select RDMA queue settings

Build the SDK with `./build.sh --rdma --bindings=java` and enable the CS RDMA listener. `BlobClient.Options.DEFAULT` tries TCP first. Select `BlobClient.TransportProtocol.kRDMA` to try RDMA first and negotiate its scatter width and in-flight depth automatically. When the selected protocol is unavailable, the SDK tries the other advertised protocol for the same disk and logs the outcome. To override either value, call `withRdmaParams(maxSge, directDepth)` before connecting. Each zero selects automatic sizing.

```java
var options = BlobClient.Options.DEFAULT
    .withTransportProtocol(BlobClient.TransportProtocol.kRDMA)
    .withRdmaParams(0, 8);
try (var client = BlobClient.connect("127.0.0.1:9700", options)) {
    var qp = client.probeAndSetParams();
    System.out.println(qp);
}
```

The optional probe opens and retains one data connection. The result reports the CS's effective width and depth for each direction. Ordinary Blob I/O can establish the same connection on demand. [Transport configuration](../design/service-discovery.md#chunkserver-data-transports)

## Select a business namespace

Register the namespace once per physical cluster. The trailing ID on `create`, `lookup` and `list` selects that namespace. Omitting it selects `default` (ID 1). Use `listNamespaces(0, 64)` to start enumerating all records, including descriptions and soft-deletion flags. [Cluster topology and namespace lifecycle](blob-namespaces.md)

```java
client.createNamespace(42, "orders", "Order events");
var name = BlobName.of("events/today");
var id = client.create(name, BlobClient.CreateOptions.replicated(1 << 20, 1), 42);
var same = client.lookup(name, 42);
```

## Unlink names by prefix

`unlinkByPrefix` requires an explicit namespace ID (1 through 65535) and a nonempty byte prefix. It unlinks each listed name from its observed Blob ID. Names outside the prefix stay bound to the same Blob. Removing the last name retires the Blob. Each page reads a separate snapshot, so pause writers and other name changes when you need to remove every match.

This example scans at most one page of 100 names with up to four concurrent unlinks.

```java
var prefix = BlobName.of("events/expired/");
var options = new BlobClient.UnlinkOptions(100, 4, 1, BlobName.EMPTY);
var result = client.unlinkByPrefix(42, prefix, options);
System.out.println(result);
```

Inspect `result.status().code()` and `causeCode()` even when `failed()` is zero. Native failures return a result with partial progress. The counts cover names removed by this call (`unlinked`), names already gone after listing (`missing`) and failed or unconfirmed removals (`failed`). An error stops further pages. Concurrent unlinks on the same page can succeed beyond the first failure.

When `hasMore()` is true, verify that the prefix still belongs to the intended workload before resuming. Reuse the same namespace and prefix and pass `result.nextAfter()` as the fourth option. This exclusive cursor stops before the first failure. Keep it as a `BlobName` to preserve the bytes. A completed scan returns an empty cursor.

The two-argument call `client.unlinkByPrefix(42, prefix)` uses the native defaults of 256 names per page, eight concurrent unlinks and unlimited pages. All pages share one control request timeout. Set a numeric option to zero to use its default. A page can contain up to 256 names and the concurrency limit is 64.

## Run the installed example

Build from the source checkout and point `sdk` at the unpacked SDK, or at the prefix where you installed its archive.

```sh
./build.sh --release --bindings=java
sdk="$PWD/output/release/sdk"
```

Set `KYTE_RS_ENDPOINT` to a reachable RootServer, and choose a new Blob name for each run. The source-file launcher below requires a JDK. It creates a single-replica Blob, waits for an asynchronous append, publishes its size and reads the bytes through a new handle. On success it prints `hello from Java`. The Blob remains available under the supplied name.

```sh
java -Djava.library.path="$sdk/libs" -cp "$sdk/bindings/java/*" \
  "$sdk/bindings/java/examples/BlobExample.java" "$KYTE_RS_ENDPOINT" examples/java-001
```

Put the JAR on your application's classpath and point `java.library.path` at the native libraries from the same SDK. A compiled application needs a Java 17+ runtime. The JNI library finds `libkytestore_sdk` and its dependencies beside it. A host-linked `--install-only` build uses `$sdk/lib` and the build host's dependency paths.

For Maven, install the supplied JAR and POM in your local repository and depend on `io.kytestore:kytestore-blob` at the SDK version. Configure the native library path when launching the JVM.

```sh
version=2.1.0
mvn install:install-file -Dfile="$sdk/bindings/java/kytestore-blob-$version.jar" \
  -DpomFile="$sdk/bindings/java/kytestore-blob-$version.pom"
```

## API and ownership

| Operation | Java interface |
| --- | --- |
| Initialize | `BlobClient.connect(endpoints)`, optionally with `BlobClient.Options`, or `BlobClient.fromFile(Path)` for an SDK YAML file |
| Names and IDs | `create`, `lookup`, `hardLink`, `rename`, `unlink`, `unlinkByPrefix`, `listNames`, `list`, `delete`. Use `BlobName.of(String)` for UTF-8 and `BlobName.ofBytes(byte[])` for a byte-exact cursor or name. `BlobId.parse` and `toString` preserve both unsigned words. |
| Layout and metadata | `CreateOptions` supports replication, EC_AW and EC_UAW. `stat` returns the published absolute EOF and first retained offset. `truncate` cuts the tail and `ftruncate` returns the retained start after releasing whole chunks. `metrics` returns OpenMetrics text. |
| Data | `open(id, Mode.APPEND)` or `open(id, Mode.READ_ONLY)`. A successful `append` returns the absolute offset and acknowledged length. `pread` returns the available prefix and an empty array at EOF. `multiPread` returns the overall status and a result for each input range, including successful ranges in a partially failed batch. |
| Publication | `sync()` publishes confirmed writes and returns the absolute EOF. A successful writer `close()` confirms final publication and releases its lease. |

Use nested try-with-resources for the client and its handles. Closing a client that has open handles reports `BUSY`. A failed handle close retains its state for a retry. Use `release()` to give up that local handle when the application abandons an unconfirmed close. It waits for admitted I/O and relinquishes local ownership without confirming publication.

`appendAsync`, `preadAsync` and `multiPreadAsync` submit directly to the native FIFO and return a `CompletableFuture`. An admission error throws before a future is returned. A final single-operation failure completes the future exceptionally. Inspect both `BlobException.status().code()` and `causeCode()`, including the cause of a `CompletionException` from `join()`. An `OUTCOME_UNKNOWN` append may already have written bytes. Reconcile the published contents before issuing another append.

Append copies the input byte array before submission returns. Reads return new byte arrays. The binding owns the direct buffers and native descriptors until completion, even when the application cancels its future. Cancellation stops observation of the result and the native operation proceeds. Java continuations can safely call the SDK. The native callback enqueues a completion. The waiting caller or the Java asynchronous executor decodes the result. Data calls accept an optional timeout in milliseconds, with zero selecting the client's default. The native limit is 64 MiB per request and 128 ranges per batch.

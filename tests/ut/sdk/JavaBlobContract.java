import io.kytestore.BlobClient;
import io.kytestore.BlobException;
import io.kytestore.BlobHandle;
import io.kytestore.BlobId;
import io.kytestore.BlobName;
import io.kytestore.BlobStatus;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

public class JavaBlobContract {
    static void check(boolean condition) {
        if (!condition) throw new AssertionError();
    }

    static void fails(int code, Runnable operation) {
        try {
            operation.run();
        } catch (BlobException error) {
            if (error.status().code() != code || error.status().causeCode() != BlobStatus.OK)
                throw new AssertionError("Expected SDK status " + code + ", received " + error.status(), error);
            return;
        } catch (CompletionException completion) {
            if (completion.getCause() instanceof BlobException error && error.status().code() == code) return;
            throw completion;
        }
        throw new AssertionError("Expected SDK status " + code);
    }

    static void local() throws Exception {
        var hex = "8000000000000000ffffffffffffffff";
        check(BlobId.parse(hex).equals(new BlobId(Long.MIN_VALUE, -1)) && BlobId.parse(hex).toString().equals(hex));
        byte[] raw = {(byte)0xff};
        var name = BlobName.ofBytes(raw);
        raw[0] = 1;
        check(name.bytes()[0] == (byte)0xff);
        check(new BlobStatus(BlobStatus.OUTCOME_UNKNOWN, BlobStatus.IO_TIMEOUT).toString().equals("outcome_unknown (io_timeout)"));
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.connect("invalid"));
        var options = new BlobClient.Options(0, 0, 0, 0, 65, 0, 0, 0, 0, 0);
        fails(BlobStatus.INVALID_ARGUMENT, () -> BlobClient.connect("127.0.0.1:1", options));
        var rdma = BlobClient.Options.DEFAULT.withTransportProtocol(BlobClient.TransportProtocol.kRDMA);
        check(rdma.rdmaMaxSge() == 0 && rdma.rdmaDirectDepth() == 0);
        var capped = BlobClient.Options.DEFAULT.withRdmaParams(7, 3)
            .withTransportProtocol(BlobClient.TransportProtocol.kRDMA);
        check(capped.rdmaMaxSge() == 7 && capped.rdmaDirectDepth() == 3);
        try {
            rdma.withRdmaParams(0, -1);
            throw new AssertionError("Negative RDMA depth accepted");
        } catch (IllegalArgumentException expected) { }
        check(BlobClient.Options.DEFAULT.transportProtocol() == BlobClient.TransportProtocol.kTCP);
        check(rdma.transportProtocol() == BlobClient.TransportProtocol.kRDMA);
        try (var client = BlobClient.connect("127.0.0.1:1", rdma)) {
            check(client.metrics().contains("# TYPE"));
        }
        Path config = Files.createTempFile("kytestore-java", ".yml");
        try {
            Files.writeString(config, "rootserver-endpoints:\n  - \"127.0.0.1:1\"\n");
            var client = BlobClient.fromFile(config);
            check(client.metrics().contains("# TYPE"));
            var invalid = client.unlinkByPrefix(BlobClient.DEFAULT_NAMESPACE_ID, BlobName.EMPTY);
            check(invalid.status().equals(new BlobStatus(BlobStatus.INVALID_ARGUMENT, BlobStatus.OK)));
            check(invalid.unlinked() == 0 && invalid.missing() == 0 && invalid.failed() == 0);
            try {
                client.unlinkByPrefix(65537, BlobName.of("j/"));
                throw new AssertionError("Namespace ID narrowed to the default namespace");
            } catch (IllegalArgumentException expected) { }
            try {
                client.probeAndSetParams();
                throw new AssertionError("TCP-only SDK accepted an RDMA probe");
            } catch (BlobException error) {
                check(error.status().code() == BlobStatus.INVALID_ARGUMENT || error.status().code() == BlobStatus.UNSUPPORTED);
            }
            client.close();
            client.close();
            fails(BlobStatus.CLOSED, client::metrics);
            fails(BlobStatus.CLOSED, client::probeAndSetParams);
            fails(BlobStatus.CLOSED, () -> client.unlinkByPrefix(1, BlobName.of("j/")));
        } finally { Files.delete(config); }
        fails(BlobStatus.NOT_FOUND, () -> BlobClient.fromFile(config));
    }

    static void live(String endpoints) throws Exception {
        var source = BlobName.of("release/java-🪁");
        var binary = BlobName.ofBytes(new byte[]{'j','/',(byte)0xff});
        var renamed = BlobName.of("release/java-renamed");
        var options = BlobClient.CreateOptions.replicated(1 << 20, 1);
        try (var client = BlobClient.connect(endpoints)) {
            int ns = 321;
            fails(BlobStatus.NAMESPACE_NOT_FOUND, () -> client.create(source, options, ns));
            client.createNamespace(ns, "java-orders", "订单🪁");
            var scoped = client.create(source, options, ns);
            var id = client.create(source, options);
            check(scoped.namespaceId() == ns && client.lookup(source, ns).equals(scoped));
            var tenantPage = client.list(BlobName.EMPTY, BlobName.EMPTY, 1, ns);
            var defaultPage = client.list(source, BlobName.EMPTY, 1);
            check(!tenantPage.hasMore() && tenantPage.entries().equals(List.of(new BlobClient.Binding(source, scoped))));
            check(!defaultPage.hasMore() && defaultPage.entries().equals(List.of(new BlobClient.Binding(source, id))));

            client.hardLink(id, binary);
            client.hardLink(scoped, binary);
            var sibling = BlobName.ofBytes(new byte[]{'j','/',(byte)0xff,'x'});
            client.hardLink(scoped, sibling);
            var prefix = BlobName.of("j/");
            var firstUnlink = client.unlinkByPrefix(ns, prefix, new BlobClient.UnlinkOptions(1, 1, 1, BlobName.EMPTY));
            check(firstUnlink.status().code() == BlobStatus.OK && firstUnlink.unlinked() == 1 && firstUnlink.hasMore());
            check(firstUnlink.nextAfter().equals(binary) && client.lookup(binary).equals(id));
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(binary, ns));
            // Rebinding the cursor name must leave it outside the resumed scan.
            client.hardLink(scoped, binary);
            var tail = client.unlinkByPrefix(ns, prefix, new BlobClient.UnlinkOptions(0, 0, 0, firstUnlink.nextAfter()));
            check(tail.status().code() == BlobStatus.OK && tail.unlinked() == 1 && !tail.hasMore());
            check(tail.nextAfter().equals(BlobName.EMPTY));
            check(client.lookup(binary, ns).equals(scoped) && client.lookup(source, ns).equals(scoped));
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(sibling, ns));
            client.unlink(scoped, binary);

            client.renameNamespace(ns, "java-sales");
            client.softDeleteNamespace(ns);
            var registry = client.listNamespaces(ns - 1, 1);
            check(registry.entries().equals(List.of(new BlobClient.Namespace(ns, "java-sales", "订单🪁", true))));
            var late = client.create(BlobName.of("late"), options, ns);
            client.delete(late);
            client.delete(scoped);
            check(id.namespaceId() == BlobClient.DEFAULT_NAMESPACE_ID);
            check(client.lookup(source).equals(id));
            fails(BlobStatus.ALREADY_EXISTS, () -> client.create(source, options));
            var page = client.listNames(id, BlobName.EMPTY, 1);
            check(page.hasMore() && page.entries().equals(List.of(binary)));
            check(client.listNames(id, binary, 1).entries().equals(List.of(source)));
            check(client.list(BlobName.of("j/"), BlobName.EMPTY, 1).entries().equals(List.of(new BlobClient.Binding(binary, id))));
            client.rename(id, source, renamed, BlobClient.RenameMode.NO_REPLACE);
            check(client.stat(id).linkCount() == 2);
            client.unlink(id, binary);

            byte[] first = {0, (byte)255, 2, 3};
            try (var writer = client.open(id, BlobClient.Mode.APPEND)) {
                fails(BlobStatus.BUSY, client::close);
                check(writer.append(first, 5000).equals(new BlobHandle.AppendResult(0, 4)));
                byte[] next = {4, 5};
                var second = writer.appendAsync(next, 5000);
                next[0] = 88;
                var third = writer.appendAsync(new byte[]{6}, 5000);
                check(writer.sync() == 7 && second.join().offset() == 4 && third.join().offset() == 6);
            }
            check(client.stat(id).publishedEnd() == 7 && client.ftruncate(id, 0) == 0);
            byte[] expected = {0, (byte)255, 2, 3, 4, 5, 6};
            var reader = client.open(id, BlobClient.Mode.READ_ONLY);
            try (reader) {
                check(Arrays.equals(reader.pread(0, 100, 5000), expected));
                check(reader.preadAsync(7, 5).join().length == 0);
                fails(BlobStatus.OUT_OF_RANGE, () -> reader.preadAsync(8, 0).join());
                check(reader.multiPread(List.of()).ranges().isEmpty());
                var ranges = List.of(new BlobHandle.ReadRange(4, 20), new BlobHandle.ReadRange(8, 1),
                                     new BlobHandle.ReadRange(0, 2));
                var batch = reader.multiPreadAsync(ranges, 5000).join();
                check(batch.status().code() == BlobStatus.OUT_OF_RANGE);
                check(Arrays.equals(batch.ranges().get(0).bytes(), new byte[]{4,5,6}));
                check(batch.ranges().get(1).status().code() == BlobStatus.OUT_OF_RANGE && batch.ranges().get(1).bytes().length == 0);
                check(Arrays.equals(batch.ranges().get(2).bytes(), new byte[]{0,(byte)255}));
                fails(BlobStatus.REQUEST_TOO_LARGE, () -> reader.pread(0, (64 << 20) + 1));

                // Cancellation affects the Java observer. Other operations and close still drain in native order.
                reader.preadAsync(0, 4).cancel(false);
                var pending = reader.preadAsync(0, 7, 5000);
                var closed = pending.thenRun(reader::close);
                check(Arrays.equals(pending.get(10, TimeUnit.SECONDS), expected));
                closed.get(10, TimeUnit.SECONDS);
            }
            fails(BlobStatus.CLOSED, () -> reader.pread(0, 1));
            var detached = client.open(id, BlobClient.Mode.READ_ONLY);
            var reads = new ArrayList<CompletableFuture<byte[]>>();
            for (int i = 0; i < 16; i++) reads.add(detached.preadAsync(0, expected.length, 5000));
            detached.release();
            detached.release();
            for (var read : reads) check(Arrays.equals(read.get(10, TimeUnit.SECONDS), expected));
            client.truncate(id, 4);
            check(client.stat(id).publishedEnd() == 4);
            client.delete(id);
            fails(BlobStatus.NOT_FOUND, () -> client.lookup(renamed));

            // The installed C++ sample produced this Blob through the same C ABI.
            var cpp = client.lookup(BlobName.of("release/blob_cpp-async"));
            try (var handle = client.open(cpp, BlobClient.Mode.READ_ONLY)) {
                check(Arrays.equals(handle.pread(0, 128), "hello from C++".getBytes(StandardCharsets.UTF_8)));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        local();
        if (args.length != 0) live(args[0]);
        System.out.println("PASS Java Blob contract");
    }
}

package io.kytestore;

import java.nio.ByteBuffer;

final class Native {
    static { System.loadLibrary("kytestore_java"); }
    private Native() {}

    static native String label(int code);
    static native long fromFile(byte[] path);
    static native long connectWithRdmaParams(byte[] seeds, int requestTimeout, int sourceTimeout, int cooldown, long memory,
                               int threads, int inflight, int readTimeout, int writeTimeout, int connections, int batch,
                               int transportProtocol, int maxSge, int directDepth);
    static native void probeAndSetParams(long client, int[] values);
    static native void releaseClient(long client);
    static native void create(long client, byte[] name, long capacity, int type, int replicas, int dataUnits,
                              int parityUnits, int stripeSize, long expectedSize, int namespaceId, long[] id);
    static native void lookup(long client, byte[] name, int namespaceId, long[] id);
    static native void link(long client, long high, long low, byte[] name);
    static native void rename(long client, long high, long low, byte[] oldName, byte[] newName, boolean replace);
    static native void unlink(long client, long high, long low, byte[] name);
    static native boolean unlinkByPrefix(long client, int namespaceId, byte[] prefix, int pageSize, int concurrency,
                                         int maxPages, byte[] afterName, long[] fields, byte[][] nextAfter);
    static native boolean list(long client, int namespaceId, long high, long low, byte[] prefix, byte[] after, byte[][] names, long[] ids);
    static native void createNamespace(long client, int id, byte[] name, byte[] description);
    static native void renameNamespace(long client, int id, byte[] name);
    static native void softDeleteNamespace(long client, int id);
    static native boolean listNamespaces(long client, int afterId, int[] ids, byte[][] names, byte[][] descriptions,
                                         boolean[] deleted);
    static native void stat(long client, long high, long low, long[] fields);
    static native void truncate(long client, long high, long low, long length);
    static native long ftruncate(long client, long high, long low, long before);
    static native void delete(long client, long high, long low);
    static native String metrics(long client);
    static native long open(long client, long high, long low, boolean append);
    static native void closeHandle(long handle);
    static native void releaseHandle(long handle);
    static native long sync(long handle);

    static native void append(long handle, ByteBuffer data, int timeout, IoRequest<?> request, ByteBuffer result);
    static native void pread(long handle, long offset, ByteBuffer data, int timeout, IoRequest<?> request, ByteBuffer result);
    static native void multiPread(long handle, long[] offsets, int[] lengths, ByteBuffer data, int timeout,
                                 IoRequest<?> request, ByteBuffer result);
    static native void deliverNext();
}

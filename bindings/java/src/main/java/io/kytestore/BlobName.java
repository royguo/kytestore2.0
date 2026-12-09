package io.kytestore;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Byte-exact Blob name, prefix or listing cursor. Text convenience methods use UTF-8. */
public final class BlobName {
    public static final BlobName EMPTY = new BlobName(new byte[0]);
    private final byte[] value;

    private BlobName(byte[] value) { this.value = value; }

    public static BlobName of(String text) {
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw new IllegalArgumentException("Blob name contains an unpaired surrogate");
        }
        return new BlobName(text.getBytes(StandardCharsets.UTF_8));
    }

    public static BlobName ofBytes(byte[] value) { return new BlobName(value.clone()); }
    public byte[] bytes() { return value.clone(); }
    byte[] nativeBytes() { return value; }

    @Override public boolean equals(Object other) {
        return other instanceof BlobName name && Arrays.equals(value, name.value);
    }

    @Override public int hashCode() { return Arrays.hashCode(value); }
    @Override public String toString() { return new String(value, StandardCharsets.UTF_8); }
}

package io.kytestore;

import java.util.HexFormat;

/** Two unsigned 64-bit words, holding the physical cluster ID and the packed business namespace and allocation sequence. */
public record BlobId(long high, long low) {
    public BlobId {
        if (high == 0 || low == 0) throw new IllegalArgumentException("Both Blob ID words must be nonzero");
    }

    public int namespaceId() { return (int)(low >>> 48); }

    public static BlobId parse(String text) {
        if (text.length() != 32) throw new IllegalArgumentException("Expected a 32-digit hexadecimal Blob ID");
        long high = HexFormat.fromHexDigitsToLong(text, 0, 16);
        long low = HexFormat.fromHexDigitsToLong(text, 16, 32);
        BlobId id = new BlobId(high, low);
        if (!id.toString().equals(text)) throw new IllegalArgumentException("Expected lowercase hexadecimal digits");
        return id;
    }

    @Override public String toString() {
        return HexFormat.of().toHexDigits(high) + HexFormat.of().toHexDigits(low);
    }
}

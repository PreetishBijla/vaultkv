package io.vaultkv.index;

import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentHashMap;

/** In-memory index: key -> where its latest value lives on disk. */
public final class KeyDir {

    public record Location(int fileId, long valueOffset, int valueSize, long timestamp) {}

    // byte[] compares by identity; ByteBuffer compares by content
    private final ConcurrentHashMap<ByteBuffer, Location> map = new ConcurrentHashMap<>();

    public Location get(byte[] key) {
        return map.get(ByteBuffer.wrap(key));
    }

    public void put(byte[] key, Location location) {
        map.put(ByteBuffer.wrap(key.clone()), location); // clone: caller may reuse the array
    }

    /** Atomically repoints a key, only if no one has changed it since 'expected' was read. */
    public boolean replace(byte[] key, Location expected, Location updated) {
        return map.replace(ByteBuffer.wrap(key), expected, updated);
    }

    public void remove(byte[] key) {
        map.remove(ByteBuffer.wrap(key));
    }

    public void clear() {
        map.clear();
    }

    public int size() {
        return map.size();
    }
}

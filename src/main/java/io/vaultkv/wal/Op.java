package io.vaultkv.wal;

/** Operation stored in a WAL record. Codes are part of the disk format: never reuse them. */
public enum Op {
    PUT((byte) 1),
    DELETE((byte) 2); // tombstone

    private final byte code;

    Op(byte code) {
        this.code = code;
    }

    byte code() {
        return code;
    }

    static Op fromCode(byte code) {
        return switch (code) {
            case 1 -> PUT;
            case 2 -> DELETE;
            default -> throw new CorruptRecordException("unknown op code " + code);
        };
    }
}

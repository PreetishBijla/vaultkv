package io.vaultkv.wal;

/** The bytes at this position are not a complete, valid record. */
public class CorruptRecordException extends RuntimeException {
    public CorruptRecordException(String message) {
        super(message);
    }
}

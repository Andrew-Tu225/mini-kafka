package com.minikafka.common.model;

/**
 * Result class for fetch operations
 */
public class FetchResult {
    private final long baseOffset;
    private final byte[][] messages;
    private final ErrorCode errorCode;
    private final String error;

    public FetchResult(long baseOffset, byte[][] messages, ErrorCode errorCode, String error) {
        this.baseOffset = baseOffset;
        this.messages = messages;
        this.errorCode = errorCode;
        this.error = error;
    }

    /**
     * The offset of the first message; message i is at baseOffset + i.
     * If there are no messages, the offset to fetch from again. -1 on error.
     */
    public long getBaseOffset() {
        return baseOffset;
    }

    /** The offset to fetch from after processing every message here. Only meaningful on success. */
    public long getNextOffset() {
        return baseOffset + messages.length;
    }

    public byte[][] getMessages() {
        return messages;
    }

    public int getMessageCount() {
        return messages.length;
    }

    /** Why the operation failed, or null on success. */
    public ErrorCode getErrorCode() {
        return errorCode;
    }

    /** A human-readable description of the failure, or null on success. */
    public String getError() {
        return error;
    }

    public boolean isSuccess() {
        return errorCode == null;
    }
}

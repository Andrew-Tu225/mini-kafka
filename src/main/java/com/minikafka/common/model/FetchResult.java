package com.minikafka.common.model;

/**
 * Result class for fetch operations
 */
public class FetchResult {
    private final long baseOffset;
    private final byte[][] messages;
    private final String error;

    public FetchResult(long baseOffset, byte[][] messages, String error) {
        this.baseOffset = baseOffset;
        this.messages = messages;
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

    public String getError() {
        return error;
    }

    public boolean isSuccess() {
        return error == null;
    }
}

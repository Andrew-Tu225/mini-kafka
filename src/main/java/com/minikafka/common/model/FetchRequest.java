package com.minikafka.common.model;

public class FetchRequest {
    private final String topic;
    private final int partition;
    private final long offset;
    private final int maxBytes;

    public FetchRequest(String topic, int partition, long offset, int maxBytes) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.maxBytes = maxBytes;
    }

    public String getTopic() {
        return topic;
    }

    public int getPartition() {
        return partition;
    }

    /** The offset of the first message to return. */
    public long getOffset() {
        return offset;
    }

    /** The most bytes of messages the broker should return in one response. */
    public int getMaxBytes() {
        return maxBytes;
    }
}

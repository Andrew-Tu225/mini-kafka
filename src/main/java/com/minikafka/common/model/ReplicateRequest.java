package com.minikafka.common.model;

/** A message the partition leader pushes to a follower, at the offset the leader assigned. */
public class ReplicateRequest {
    private final String topic;
    private final int partition;
    private final long offset;
    private final byte[] message;

    public ReplicateRequest(String topic, int partition, long offset, byte[] message) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.message = message;
    }

    public String getTopic() {
        return topic;
    }

    public int getPartition() {
        return partition;
    }

    /** The offset the leader assigned; the follower must write the message at this offset. */
    public long getOffset() {
        return offset;
    }

    public byte[] getMessage() {
        return message;
    }
}

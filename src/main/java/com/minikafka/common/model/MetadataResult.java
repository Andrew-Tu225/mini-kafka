package com.minikafka.common.model;

import java.util.List;

/**
 * Result class for metadata operations
 */
public class MetadataResult {
    private final List<BrokerInfo> brokers;
    private final List<TopicMetadata> topics;
    private final ErrorCode errorCode;
    private final String error;

    public MetadataResult(List<BrokerInfo> brokers, List<TopicMetadata> topics, ErrorCode errorCode, String error) {
        this.brokers = brokers;
        this.topics = topics;
        this.errorCode = errorCode;
        this.error = error;
    }

    public List<BrokerInfo> getBrokers() {
        return brokers;
    }

    public List<TopicMetadata> getTopics() {
        return topics;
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

package com.minikafka.common.model;

import java.util.List;

/**
 * Topic metadata class
 */
public class TopicMetadata {
    private final String name;
    private final List<PartitionMetadata> partitions;

    public TopicMetadata(String name, List<PartitionMetadata> partitions) {
        this.name = name;
        this.partitions = partitions;
    }

    public String getName() {
        return name;
    }

    public List<PartitionMetadata> getPartitions() {
        return partitions;
    }
}

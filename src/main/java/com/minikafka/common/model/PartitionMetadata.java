package com.minikafka.common.model;

import java.util.List;

/**
 * Partition metadata class
 */
public class PartitionMetadata {
    private final int id;
    private final int leader;
    private final List<Integer> replicas;

    public PartitionMetadata(int id, int leader, List<Integer> replicas) {
        this.id = id;
        this.leader = leader;
        this.replicas = replicas;
    }

    public int getId() {
        return id;
    }

    public int getLeader() {
        return leader;
    }

    public List<Integer> getReplicas() {
        return replicas;
    }
}

package com.minikafka.common.model;

/**
 * Result class for create-topic operations
 */
public class CreateTopicResult {
    private final String error;

    /** @param error why the topic was not created, or null if it was */
    public CreateTopicResult(String error) {
        this.error = error;
    }

    public String getError() {
        return error;
    }

    public boolean isSuccess() {
        return error == null;
    }
}

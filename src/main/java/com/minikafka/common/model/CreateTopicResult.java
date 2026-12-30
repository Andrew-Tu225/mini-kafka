package com.minikafka.common.model;

/**
 * Result class for create-topic operations
 */
public class CreateTopicResult {
    private final ErrorCode errorCode;
    private final String error;

    /** Both arguments are null if the topic was created. */
    public CreateTopicResult(ErrorCode errorCode, String error) {
        this.errorCode = errorCode;
        this.error = error;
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

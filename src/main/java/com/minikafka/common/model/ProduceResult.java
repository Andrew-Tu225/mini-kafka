package com.minikafka.common.model;

/**
 * Result class for produce operations
 */
public class ProduceResult {
    private final long offset;
    private final ErrorCode errorCode;
    private final String error;

    public ProduceResult(long offset, ErrorCode errorCode, String error) {
        this.offset = offset;
        this.errorCode = errorCode;
        this.error = error;
    }

    public long getOffset() {
        return offset;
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

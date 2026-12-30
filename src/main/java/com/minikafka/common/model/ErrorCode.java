package com.minikafka.common.model;

/**
 * Why a request failed, so a client can react without parsing the error message.
 *
 * <p>The code is what goes over the wire. Never change or reuse one; give a new error a new number.
 */
public enum ErrorCode {
    /** Any failure without a more specific code, or a code this version doesn't know. */
    UNKNOWN(-1),
    /** The request was malformed or its type is not supported. */
    INVALID_REQUEST(1),
    UNKNOWN_TOPIC(2),
    /** This broker doesn't lead the partition; refresh the metadata and retry with the leader. */
    NOT_LEADER(3),
    OFFSET_OUT_OF_RANGE(4),
    TOPIC_ALREADY_EXISTS(5),
    /** The replication factor is below 1 or higher than the number of brokers. */
    INVALID_REPLICATION_FACTOR(6);

    private final short code;

    ErrorCode(int code) {
        this.code = (short) code;
    }

    public short getCode() {
        return code;
    }

    /** Finds the error for a wire code. Returns {@link #UNKNOWN} for codes added by a newer version. */
    public static ErrorCode fromCode(short code) {
        for (ErrorCode errorCode : values()) {
            if (errorCode.code == code) {
                return errorCode;
            }
        }
        return UNKNOWN;
    }
}

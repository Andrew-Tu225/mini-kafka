package com.minikafka.common.protocol;

import com.minikafka.common.model.BrokerInfo;
import com.minikafka.common.model.CreateTopicRequest;
import com.minikafka.common.model.CreateTopicResult;
import com.minikafka.common.model.ErrorCode;
import com.minikafka.common.model.FetchRequest;
import com.minikafka.common.model.FetchResult;
import com.minikafka.common.model.MetadataResult;
import com.minikafka.common.model.PartitionMetadata;
import com.minikafka.common.model.ProduceRequest;
import com.minikafka.common.model.ProduceResult;
import com.minikafka.common.model.ReplicateRequest;
import com.minikafka.common.model.TopicMetadata;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * The mini-kafka wire format: message type constants, and an encoder and decoder for each message.
 * An encoder and its decoder must handle the same fields in the same order.
 */
public final class Protocol {

    // Client request types
    public static final byte PRODUCE = 0x01;
    public static final byte FETCH = 0x02;
    public static final byte METADATA = 0x03;
    public static final byte CREATE_TOPIC = 0x04;

    // Broker response types
    public static final byte PRODUCE_RESPONSE = 0x11;
    public static final byte FETCH_RESPONSE = 0x12;
    public static final byte METADATA_RESPONSE = 0x13;
    public static final byte CREATE_TOPIC_RESPONSE = 0x14;
    public static final byte ERROR_RESPONSE = 0x1F;

    // Internal broker communication
    public static final byte REPLICATE = 0x21;
    public static final byte REPLICATE_ACK = 0x22;
    public static final byte TOPIC_NOTIFICATION = 0x23;

    /** Status byte in produce and create-topic responses: the operation succeeded. */
    public static final byte STATUS_OK = 0;

    private Protocol() {
    }

    // ---------------------------------------------------------------------
    // Request encoders (client side)
    // ---------------------------------------------------------------------

    public static ByteBuffer encodeProduceRequest(String topic, int partition, byte[] message) {
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + stringSize(topic) + Integer.BYTES + Integer.BYTES + message.length);
        buffer.put(PRODUCE);
        writeString(buffer, topic);
        buffer.putInt(partition);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeFetchRequest(String topic, int partition, long offset, int maxBytes) {
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + stringSize(topic) + Integer.BYTES + Long.BYTES + Integer.BYTES);
        buffer.put(FETCH);
        writeString(buffer, topic);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxBytes);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeMetadataRequest() {
        ByteBuffer buffer = ByteBuffer.allocate(Byte.BYTES);
        buffer.put(METADATA);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeCreateTopicRequest(String topic, int numPartitions, short replicationFactor) {
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + stringSize(topic) + Integer.BYTES + Short.BYTES);
        buffer.put(CREATE_TOPIC);
        writeString(buffer, topic);
        buffer.putInt(numPartitions);
        buffer.putShort(replicationFactor);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeReplicationRequest(String topic, int partition, long offset, byte[] message) {
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + stringSize(topic) + Integer.BYTES + Long.BYTES + Integer.BYTES + message.length);
        buffer.put(REPLICATE);
        writeString(buffer, topic);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(message.length);
        buffer.put(message);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeTopicNotification(String topic) {
        ByteBuffer buffer = ByteBuffer.allocate(Byte.BYTES + stringSize(topic));
        buffer.put(TOPIC_NOTIFICATION);
        writeString(buffer, topic);
        buffer.flip();
        return buffer;
    }

    // ---------------------------------------------------------------------
    // Request decoders (server side)
    //
    // The broker's dispatcher reads the request type byte to pick a decoder, so
    // each decoder starts at the first field after it. METADATA has no decoder:
    // the type byte is the whole request.
    //
    // Malformed input throws IllegalArgumentException or BufferUnderflowException.
    // ---------------------------------------------------------------------

    /** Decodes the body of a {@link #PRODUCE} request: topic, partition, message. */
    public static ProduceRequest decodeProduceRequest(ByteBuffer buffer) {
        String topic = readString(buffer);
        int partition = buffer.getInt();
        byte[] message = readBytes(buffer);
        return new ProduceRequest(topic, partition, message);
    }

    /** Decodes the body of a {@link #FETCH} request: topic, partition, offset, maxBytes. */
    public static FetchRequest decodeFetchRequest(ByteBuffer buffer) {
        String topic = readString(buffer);
        int partition = buffer.getInt();
        long offset = buffer.getLong();
        int maxBytes = buffer.getInt();
        return new FetchRequest(topic, partition, offset, maxBytes);
    }

    /** Decodes the body of a {@link #CREATE_TOPIC} request: topic, numPartitions, replicationFactor. */
    public static CreateTopicRequest decodeCreateTopicRequest(ByteBuffer buffer) {
        String topic = readString(buffer);
        int numPartitions = buffer.getInt();
        short replicationFactor = buffer.getShort();
        return new CreateTopicRequest(topic, numPartitions, replicationFactor);
    }

    /** Decodes the body of a {@link #REPLICATE} request: topic, partition, offset, message. */
    public static ReplicateRequest decodeReplicationRequest(ByteBuffer buffer) {
        String topic = readString(buffer);
        int partition = buffer.getInt();
        long offset = buffer.getLong();
        byte[] message = readBytes(buffer);
        return new ReplicateRequest(topic, partition, offset, message);
    }

    /** Decodes the body of a {@link #TOPIC_NOTIFICATION}: the topic name. */
    public static String decodeTopicNotification(ByteBuffer buffer) {
        return readString(buffer);
    }

    // ---------------------------------------------------------------------
    // Response encoders (server side)
    // ---------------------------------------------------------------------

    /**
     * Encodes a {@link #PRODUCE_RESPONSE}: the offset the message was written at, then a status byte.
     * Read by {@link #decodeProduceResponse}.
     */
    public static ByteBuffer encodeProduceResponse(long offset, byte status) {
        ByteBuffer buffer = ByteBuffer.allocate(Byte.BYTES + Long.BYTES + Byte.BYTES);
        buffer.put(PRODUCE_RESPONSE);
        buffer.putLong(offset);
        buffer.put(status);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a {@link #FETCH_RESPONSE}: the base offset, a message count, then each message as an
     * int length and its bytes. Messages must be contiguous: message i is at baseOffset + i.
     * With no messages, baseOffset is the offset the client should fetch from next.
     * Read by {@link #decodeFetchResponse}.
     */
    public static ByteBuffer encodeFetchResponse(long baseOffset, byte[][] messages) {
        int size = Byte.BYTES + Long.BYTES + Integer.BYTES;
        for (byte[] message : messages) {
            size += Integer.BYTES + message.length;
        }

        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(FETCH_RESPONSE);
        buffer.putLong(baseOffset);
        buffer.putInt(messages.length);
        for (byte[] message : messages) {
            buffer.putInt(message.length);
            buffer.put(message);
        }
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a {@link #METADATA_RESPONSE}:
     * <pre>
     * brokerCount, then per broker:       id, host, port
     * topicCount,  then per topic:        name, partitionCount,
     *              then per partition:    id, leader, replicaCount, replica ids
     * </pre>
     * Read by {@link #decodeMetadataResponse}.
     */
    public static ByteBuffer encodeMetadataResponse(List<BrokerInfo> brokers, List<TopicMetadata> topics) {
        // resolve the byte size needed to allocate
        int size = Byte.BYTES + Integer.BYTES;
        for (BrokerInfo broker : brokers) {
            size += Integer.BYTES + stringSize(broker.getHost()) + Integer.BYTES;
        }
        size += Integer.BYTES;
        for (TopicMetadata topic : topics) {
            size += stringSize(topic.getName()) + Integer.BYTES;
            for (PartitionMetadata partition : topic.getPartitions()) {
                size += 3 * Integer.BYTES + partition.getReplicas().size() * Integer.BYTES;
            }
        }

        // write the fields in the order the decoder reads them.
        ByteBuffer buffer = ByteBuffer.allocate(size);
        buffer.put(METADATA_RESPONSE);

        buffer.putInt(brokers.size());
        for (BrokerInfo broker : brokers) {
            buffer.putInt(broker.getId());
            writeString(buffer, broker.getHost());
            buffer.putInt(broker.getPort());
        }

        buffer.putInt(topics.size());
        for (TopicMetadata topic : topics) {
            writeString(buffer, topic.getName());
            buffer.putInt(topic.getPartitions().size());
            for (PartitionMetadata partition : topic.getPartitions()) {
                buffer.putInt(partition.getId());
                buffer.putInt(partition.getLeader());
                buffer.putInt(partition.getReplicas().size());
                for (int replicaId : partition.getReplicas()) {
                    buffer.putInt(replicaId);
                }
            }
        }
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes a {@link #CREATE_TOPIC_RESPONSE}: a status byte.
     * To say why a topic was not created, send {@link #encodeErrorResponse} instead.
     * Read by {@link #decodeCreateTopicResponse}.
     */
    public static ByteBuffer encodeCreateTopicResponse(byte status) {
        ByteBuffer buffer = ByteBuffer.allocate(Byte.BYTES + Byte.BYTES);
        buffer.put(CREATE_TOPIC_RESPONSE);
        buffer.put(status);
        buffer.flip();
        return buffer;
    }

    /**
     * Encodes an {@link #ERROR_RESPONSE}: a short error code, then a UTF-8 error message.
     * Every response decoder recognises it in place of its normal response.
     */
    public static ByteBuffer encodeErrorResponse(ErrorCode errorCode, String message) {
        ByteBuffer buffer = ByteBuffer.allocate(Byte.BYTES + Short.BYTES + stringSize(message));
        buffer.put(ERROR_RESPONSE);
        buffer.putShort(errorCode.getCode());
        writeString(buffer, message);
        buffer.flip();
        return buffer;
    }

    // ---------------------------------------------------------------------
    // Response decoders (client side)
    //
    // Unlike the request decoders, these read the type byte themselves, because
    // any response can be an ERROR_RESPONSE instead of the expected type.
    // ---------------------------------------------------------------------

    public static ProduceResult decodeProduceResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != PRODUCE_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                ErrorCode errorCode = readErrorCode(buffer);
                return new ProduceResult(-1, errorCode, readString(buffer));
            }
            return new ProduceResult(-1, ErrorCode.UNKNOWN, "Invalid response type");
        }

        long offset = buffer.getLong();
        byte status = buffer.get();

        if (status != STATUS_OK) {
            return new ProduceResult(offset, ErrorCode.UNKNOWN, "produce failed");
        }
        return new ProduceResult(offset, null, null);
    }

    public static FetchResult decodeFetchResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != FETCH_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                ErrorCode errorCode = readErrorCode(buffer);
                return new FetchResult(-1, new byte[0][], errorCode, readString(buffer));
            }
            return new FetchResult(-1, new byte[0][], ErrorCode.UNKNOWN, "Invalid response type");
        }

        long baseOffset = buffer.getLong();
        int messageCount = readCount(buffer, Integer.BYTES);
        byte[][] messages = new byte[messageCount][];

        for (int i = 0; i < messageCount; i++) {
            messages[i] = readBytes(buffer);
        }
        return new FetchResult(baseOffset, messages, null, null);
    }

    public static MetadataResult decodeMetadataResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != METADATA_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                ErrorCode errorCode = readErrorCode(buffer);
                return new MetadataResult(new ArrayList<>(), new ArrayList<>(), errorCode, readString(buffer));
            }
            return new MetadataResult(new ArrayList<>(), new ArrayList<>(), ErrorCode.UNKNOWN, "Invalid response type");
        }

        // Parse broker info
        int brokerCount = readCount(buffer, Integer.BYTES + Short.BYTES + Integer.BYTES);
        List<BrokerInfo> brokers = new ArrayList<>();

        for (int i = 0; i < brokerCount; i++) {
            int brokerId = buffer.getInt();
            String host = readString(buffer);
            int port = buffer.getInt();

            brokers.add(new BrokerInfo(brokerId, host, port));
        }

        // Parse topic metadata
        int topicCount = readCount(buffer, Short.BYTES + Integer.BYTES);
        List<TopicMetadata> topics = new ArrayList<>();

        for (int i = 0; i < topicCount; i++) {
            String topicName = readString(buffer);

            int partitionCount = readCount(buffer, 3 * Integer.BYTES);
            List<PartitionMetadata> partitions = new ArrayList<>();

            for (int j = 0; j < partitionCount; j++) {
                int partitionId = buffer.getInt();
                int leaderId = buffer.getInt();

                int replicas = readCount(buffer, Integer.BYTES);
                List<Integer> replicaIds = new ArrayList<>();

                for (int k = 0; k < replicas; k++) {
                    replicaIds.add(buffer.getInt());
                }

                partitions.add(new PartitionMetadata(partitionId, leaderId, replicaIds));
            }

            topics.add(new TopicMetadata(topicName, partitions));
        }

        return new MetadataResult(brokers, topics, null, null);
    }

    public static CreateTopicResult decodeCreateTopicResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != CREATE_TOPIC_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                ErrorCode errorCode = readErrorCode(buffer);
                return new CreateTopicResult(errorCode, readString(buffer));
            }
            return new CreateTopicResult(ErrorCode.UNKNOWN, "Invalid response type");
        }

        byte status = buffer.get();
        if (status != STATUS_OK) {
            return new CreateTopicResult(ErrorCode.UNKNOWN, "create topic failed");
        }
        return new CreateTopicResult(null, null);
    }

    // ---------------------------------------------------------------------
    // Framing
    // ---------------------------------------------------------------------

    /** Prefixes a payload with its size as a 4-byte int, ready to send. */
    public static ByteBuffer frame(ByteBuffer payload) {
        ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + payload.remaining());
        buffer.putInt(payload.remaining());
        buffer.put(payload);
        buffer.flip();
        return buffer;
    }

    // ---------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------

    /** Writes a short length prefix followed by the string's UTF-8 bytes. The inverse of {@link #readString}. */
    private static void writeString(ByteBuffer buffer, String value) {
        byte[] bytes = utf8(value);
        buffer.putShort((short) bytes.length);
        buffer.put(bytes);
    }

    /** The number of bytes {@link #writeString} will write for this string. */
    private static int stringSize(String value) {
        return Short.BYTES + utf8(value).length;
    }

    /** UTF-8 bytes of a string, rejecting ones too long for a short length prefix. */
    private static byte[] utf8(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("String too long for the protocol: " + bytes.length + " bytes");
        }
        return bytes;
    }

    /** Reads a short length prefix followed by that many UTF-8 bytes. */
    private static String readString(ByteBuffer buffer) {
        short length = buffer.getShort();
        if (length < 0 || length > buffer.remaining()) {
            throw new IllegalArgumentException("Invalid string length: " + length);
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Reads the short error code at the start of an error response. */
    private static ErrorCode readErrorCode(ByteBuffer buffer) {
        return ErrorCode.fromCode(buffer.getShort());
    }

    /** Reads an int length prefix followed by that many raw bytes. */
    private static byte[] readBytes(ByteBuffer buffer) {
        int length = buffer.getInt();
        if (length < 0 || length > buffer.remaining()) {
            throw new IllegalArgumentException("Invalid byte array length: " + length);
        }
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return bytes;
    }

    /**
     * Reads an int element count and rejects it if the remaining bytes could not
     * possibly hold that many elements of at least minElementSize bytes each.
     */
    private static int readCount(ByteBuffer buffer, int minElementSize) {
        int count = buffer.getInt();
        if (count < 0 || (long) count * minElementSize > buffer.remaining()) {
            throw new IllegalArgumentException("Invalid element count: " + count);
        }
        return count;
    }
}

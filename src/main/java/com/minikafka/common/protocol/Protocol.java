package com.minikafka.common.protocol;

import com.minikafka.common.model.*;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class Protocol {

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

    public static ByteBuffer encodeProduceRequest(String topic, int partition, byte[] messages) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + Short.BYTES + topicBytes.length + Integer.BYTES + Integer.BYTES + messages.length
        );
        buffer.put(PRODUCE);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(partition);
        buffer.putInt(messages.length);
        buffer.put(messages);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeFetchRequest(String topic, int partition, long offset, int maxByte) {
        byte[] topicBuffer = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + Short.BYTES + topicBuffer.length + Integer.BYTES + Long.BYTES + Integer.BYTES
        );
        buffer.put(FETCH);
        buffer.putShort((short) topicBuffer.length);
        buffer.put(topicBuffer);
        buffer.putInt(partition);
        buffer.putLong(offset);
        buffer.putInt(maxByte);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeMetadataRequest() {
        ByteBuffer buffer = ByteBuffer.allocate(1);
        buffer.put(METADATA);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeCreateTopicRequest(String topic, int numPartitions, short replicationFactor) {
        byte[] topicBuffer = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + Short.BYTES + topicBuffer.length + Integer.BYTES + Short.BYTES
        );
        buffer.put(CREATE_TOPIC);
        buffer.putShort((short) topicBuffer.length);
        buffer.put(topicBuffer);
        buffer.putInt(numPartitions);
        buffer.putShort(replicationFactor);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeReplicationRequest(String topic, int numPartitions, long offset, byte[] messages) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + Short.BYTES + topicBytes.length + Integer.BYTES + Long.BYTES + Integer.BYTES + messages.length
        );
        buffer.put(REPLICATE);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.putInt(numPartitions);
        buffer.putLong(offset);
        buffer.putInt(messages.length);
        buffer.put(messages);
        buffer.flip();
        return buffer;
    }

    public static ByteBuffer encodeTopicNotification(String topic) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                Byte.BYTES + Short.BYTES + topicBytes.length);
        buffer.put(TOPIC_NOTIFICATION);
        buffer.putShort((short) topicBytes.length);
        buffer.put(topicBytes);
        buffer.flip();
        return buffer;
    }

    public static ProduceResult decodeProduceResponse(ByteBuffer buffer) {
        byte requestType = buffer.get();
        if (requestType != PRODUCE_RESPONSE) {
            if (requestType == ERROR_RESPONSE) {
                String errorMessage = readString(buffer);
                return new ProduceResult(-1, errorMessage);
            }
            return new ProduceResult(-1, "Invalid response type");
        }

        long offset = buffer.getLong();
        byte status = buffer.get();

        return new ProduceResult(offset, status == 0 ? null : "produce failed");
    }

    public static FetchResult decodeFetchResponse(ByteBuffer buffer) {
        byte requestType = buffer.get();
        if (requestType != FETCH_RESPONSE) {
            if (requestType == ERROR_RESPONSE) {
                String error = readString(buffer);
                return new FetchResult(new byte[0][], error);
            }
            return new FetchResult(new byte[0][], "Invalid response type");
        }

        int messageCount = readCount(buffer, Integer.BYTES);
        byte[][] messages = new byte[messageCount][];

        for (int i = 0; i < messageCount; i++) {
            messages[i] = readBytes(buffer);
        }
        return new FetchResult(messages, null);
    }

    public static MetadataResult decodeMetadataResponse(ByteBuffer buffer) {
        byte responseType = buffer.get();
        if (responseType != METADATA_RESPONSE) {
            if (responseType == ERROR_RESPONSE) {
                String error = readString(buffer);
                return new MetadataResult(new ArrayList<>(), new ArrayList<>(), error);
            }
            return new MetadataResult(new ArrayList<>(), new ArrayList<>(), "Invalid response type");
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

        return new MetadataResult(brokers, topics, null);
    }

    public static ByteBuffer frame(ByteBuffer payload) {
        ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + payload.remaining());
        buffer.putInt(payload.remaining());
        buffer.put(payload);
        buffer.flip();
        return buffer;
    }

    // ---------------------------------------------------------------------
    // Request decoders (server side).
    //
    // Convention: the broker's dispatcher reads the request type byte to pick
    // a decoder, so each decoder starts at the first field after it. Each one
    // reads the same fields, in the same order, as its encoder writes them.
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

    // METADATA requests have no body: the type byte is the whole request.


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

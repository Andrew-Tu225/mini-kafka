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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProtocolTest {

    /** Non-ASCII on purpose: its UTF-8 byte length differs from its character count. */
    private static final String TOPIC = "café-主题";

    /** Not valid UTF-8 on purpose: messages are raw bytes and must survive unchanged. */
    private static final byte[] BINARY_MESSAGE = {0, (byte) 0xFF, (byte) 0xC3, 0x28, 42};

    /** Does what the broker's dispatcher does: checks and consumes the type byte. */
    private static ByteBuffer body(ByteBuffer encoded, byte expectedType) {
        assertEquals(expectedType, encoded.get(), "request type byte");
        return encoded;
    }

    @Nested
    class RequestRoundTrips {

        @Test
        void produce() {
            ByteBuffer buf = body(Protocol.encodeProduceRequest(TOPIC, 3, BINARY_MESSAGE), Protocol.PRODUCE);

            ProduceRequest req = Protocol.decodeProduceRequest(buf);

            assertEquals(TOPIC, req.getTopic());
            assertEquals(3, req.getPartition());
            assertArrayEquals(BINARY_MESSAGE, req.getMessage());
            assertFalse(buf.hasRemaining(), "decoder should consume the whole body");
        }

        @Test
        void produceWithEmptyMessage() {
            ByteBuffer buf = body(Protocol.encodeProduceRequest(TOPIC, 0, new byte[0]), Protocol.PRODUCE);

            ProduceRequest req = Protocol.decodeProduceRequest(buf);

            assertArrayEquals(new byte[0], req.getMessage());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void fetch() {
            long bigOffset = 1L << 40; // past Integer.MAX_VALUE, so it must travel as a long
            ByteBuffer buf = body(Protocol.encodeFetchRequest(TOPIC, 2, bigOffset, 1 << 20), Protocol.FETCH);

            FetchRequest req = Protocol.decodeFetchRequest(buf);

            assertEquals(TOPIC, req.getTopic());
            assertEquals(2, req.getPartition());
            assertEquals(bigOffset, req.getOffset());
            assertEquals(1 << 20, req.getMaxBytes());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void createTopic() {
            ByteBuffer buf = body(Protocol.encodeCreateTopicRequest(TOPIC, 6, (short) 3), Protocol.CREATE_TOPIC);

            CreateTopicRequest req = Protocol.decodeCreateTopicRequest(buf);

            assertEquals(TOPIC, req.getTopic());
            assertEquals(6, req.getNumPartitions());
            assertEquals(3, req.getReplicationFactor());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void replicate() {
            ByteBuffer buf = body(Protocol.encodeReplicationRequest(TOPIC, 1, 99L, BINARY_MESSAGE), Protocol.REPLICATE);

            ReplicateRequest req = Protocol.decodeReplicationRequest(buf);

            assertEquals(TOPIC, req.getTopic());
            assertEquals(1, req.getPartition());
            assertEquals(99L, req.getOffset());
            assertArrayEquals(BINARY_MESSAGE, req.getMessage());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void topicNotification() {
            ByteBuffer buf = body(Protocol.encodeTopicNotification(TOPIC), Protocol.TOPIC_NOTIFICATION);

            assertEquals(TOPIC, Protocol.decodeTopicNotification(buf));
            assertFalse(buf.hasRemaining());
        }

        @Test
        void metadataIsJustTheTypeByte() {
            ByteBuffer buf = body(Protocol.encodeMetadataRequest(), Protocol.METADATA);

            assertFalse(buf.hasRemaining());
        }
    }

    @Nested
    class Framing {

        @Test
        void prefixesPayloadWithItsSize() {
            ByteBuffer payload = Protocol.encodeProduceRequest(TOPIC, 0, BINARY_MESSAGE);
            int payloadSize = payload.remaining();

            ByteBuffer framed = Protocol.frame(payload);

            assertEquals(Integer.BYTES + payloadSize, framed.remaining(), "frame should be flipped, ready to read");
            assertEquals(payloadSize, framed.getInt());
            assertEquals(Protocol.PRODUCE, framed.get(), "payload follows the size prefix");
        }
    }

    @Nested
    class CorruptInput {

        @Test
        void stringLengthPastEndOfBuffer() {
            ByteBuffer buf = ByteBuffer.allocate(Short.BYTES).putShort((short) 500).flip(); // claims 500, has 0

            assertThrows(IllegalArgumentException.class, () -> Protocol.decodeTopicNotification(buf));
        }

        @Test
        void negativeStringLength() {
            ByteBuffer buf = ByteBuffer.allocate(Short.BYTES).putShort((short) -1).flip();

            assertThrows(IllegalArgumentException.class, () -> Protocol.decodeTopicNotification(buf));
        }

        @Test
        void messageLengthPastEndOfBuffer() {
            byte[] topic = "t".getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(Short.BYTES + topic.length + 2 * Integer.BYTES)
                    .putShort((short) topic.length).put(topic)
                    .putInt(0)                  // partition
                    .putInt(Integer.MAX_VALUE)  // message length: would be a 2 GB allocation
                    .flip();

            assertThrows(IllegalArgumentException.class, () -> Protocol.decodeProduceRequest(buf));
        }

        @Test
        void hugeElementCountInFetchResponse() {
            ByteBuffer buf = ByteBuffer.allocate(Byte.BYTES + Long.BYTES + Integer.BYTES)
                    .put(Protocol.FETCH_RESPONSE)
                    .putLong(0L)                // base offset
                    .putInt(Integer.MAX_VALUE)  // message count with no messages behind it
                    .flip();

            assertThrows(IllegalArgumentException.class, () -> Protocol.decodeFetchResponse(buf));
        }
    }

    @Nested
    class ResponseRoundTrips {

        @Test
        void produceSuccess() {
            ByteBuffer buf = Protocol.encodeProduceResponse(42L, Protocol.STATUS_OK);

            ProduceResult result = Protocol.decodeProduceResponse(buf);

            assertTrue(result.isSuccess());
            assertEquals(42L, result.getOffset());
            assertNull(result.getError());
            assertFalse(buf.hasRemaining(), "decoder should consume the whole response");
        }

        @Test
        void produceWithFailureStatus() {
            ProduceResult result = Protocol.decodeProduceResponse(Protocol.encodeProduceResponse(7L, (byte) 1));

            assertFalse(result.isSuccess());
        }

        @Test
        void fetch() {
            byte[][] messages = {BINARY_MESSAGE, new byte[0], "hello".getBytes(StandardCharsets.UTF_8)};
            ByteBuffer buf = Protocol.encodeFetchResponse(1L << 40, messages);

            FetchResult result = Protocol.decodeFetchResponse(buf);

            assertTrue(result.isSuccess());
            assertEquals(1L << 40, result.getBaseOffset());
            assertEquals((1L << 40) + 3, result.getNextOffset());
            assertEquals(3, result.getMessageCount());
            for (int i = 0; i < messages.length; i++) {
                assertArrayEquals(messages[i], result.getMessages()[i], "message " + i);
            }
            assertFalse(buf.hasRemaining());
        }

        @Test
        void fetchWithNoMessages() {
            ByteBuffer buf = Protocol.encodeFetchResponse(5L, new byte[0][]);

            FetchResult result = Protocol.decodeFetchResponse(buf);

            assertTrue(result.isSuccess());
            assertEquals(5L, result.getNextOffset(), "a caught-up client should stay at the same offset");
            assertEquals(0, result.getMessageCount());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void metadata() {
            List<BrokerInfo> brokers = List.of(
                    new BrokerInfo(1, "localhost", 9091),
                    new BrokerInfo(2, "broker-二.example", 9092));
            List<TopicMetadata> topics = List.of(
                    new TopicMetadata(TOPIC, List.of(
                            new PartitionMetadata(0, 1, List.of(1, 2)),
                            new PartitionMetadata(1, 2, List.of(2, 1)))),
                    new TopicMetadata("empty-topic", List.of()));
            ByteBuffer buf = Protocol.encodeMetadataResponse(brokers, topics);

            MetadataResult result = Protocol.decodeMetadataResponse(buf);

            assertTrue(result.isSuccess());
            assertEquals(2, result.getBrokers().size());
            for (int i = 0; i < brokers.size(); i++) {
                BrokerInfo expected = brokers.get(i);
                BrokerInfo actual = result.getBrokers().get(i);
                assertEquals(expected.getId(), actual.getId());
                assertEquals(expected.getHost(), actual.getHost());
                assertEquals(expected.getPort(), actual.getPort());
            }

            assertEquals(2, result.getTopics().size());
            TopicMetadata topic = result.getTopics().get(0);
            assertEquals(TOPIC, topic.getName());
            assertEquals(2, topic.getPartitions().size());
            PartitionMetadata p1 = topic.getPartitions().get(1);
            assertEquals(1, p1.getId());
            assertEquals(2, p1.getLeader());
            assertEquals(List.of(2, 1), p1.getReplicas());

            assertEquals("empty-topic", result.getTopics().get(1).getName());
            assertTrue(result.getTopics().get(1).getPartitions().isEmpty());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void metadataForEmptyCluster() {
            ByteBuffer buf = Protocol.encodeMetadataResponse(List.of(), List.of());

            MetadataResult result = Protocol.decodeMetadataResponse(buf);

            assertTrue(result.isSuccess());
            assertTrue(result.getBrokers().isEmpty());
            assertTrue(result.getTopics().isEmpty());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void createTopicSuccess() {
            ByteBuffer buf = Protocol.encodeCreateTopicResponse(Protocol.STATUS_OK);

            CreateTopicResult result = Protocol.decodeCreateTopicResponse(buf);

            assertTrue(result.isSuccess());
            assertNull(result.getError());
            assertFalse(buf.hasRemaining());
        }

        @Test
        void createTopicWithFailureStatus() {
            CreateTopicResult result =
                    Protocol.decodeCreateTopicResponse(Protocol.encodeCreateTopicResponse((byte) 1));

            assertFalse(result.isSuccess());
        }

        @Test
        void errorResponseIsRecognisedByEveryDecoder() {
            ErrorCode code = ErrorCode.UNKNOWN_TOPIC;
            String error = "Unknown topic: café";

            ProduceResult produce = Protocol.decodeProduceResponse(Protocol.encodeErrorResponse(code, error));
            assertFalse(produce.isSuccess());
            assertEquals(code, produce.getErrorCode());
            assertEquals(error, produce.getError());

            FetchResult fetch = Protocol.decodeFetchResponse(Protocol.encodeErrorResponse(code, error));
            assertFalse(fetch.isSuccess());
            assertEquals(code, fetch.getErrorCode());
            assertEquals(error, fetch.getError());

            MetadataResult metadata = Protocol.decodeMetadataResponse(Protocol.encodeErrorResponse(code, error));
            assertFalse(metadata.isSuccess());
            assertEquals(code, metadata.getErrorCode());
            assertEquals(error, metadata.getError());

            CreateTopicResult create = Protocol.decodeCreateTopicResponse(Protocol.encodeErrorResponse(code, error));
            assertFalse(create.isSuccess());
            assertEquals(code, create.getErrorCode());
            assertEquals(error, create.getError());
        }

        @Test
        void everyErrorCodeSurvivesARoundTrip() {
            for (ErrorCode code : ErrorCode.values()) {
                ByteBuffer buf = Protocol.encodeErrorResponse(code, "failed");

                assertEquals(code, Protocol.decodeProduceResponse(buf).getErrorCode());
                assertFalse(buf.hasRemaining());
            }
        }

        @Test
        void unrecognisedErrorCodeBecomesUnknown() {
            ByteBuffer buf = Protocol.encodeErrorResponse(ErrorCode.NOT_LEADER, "from a newer broker");
            buf.putShort(Byte.BYTES, (short) 999); // overwrite the code, just after the type byte

            ProduceResult result = Protocol.decodeProduceResponse(buf);

            assertEquals(ErrorCode.UNKNOWN, result.getErrorCode());
            assertEquals("from a newer broker", result.getError());
        }

        @Test
        void stringTooLongForShortLengthIsRejected() {
            String tooLong = "x".repeat(Short.MAX_VALUE + 1);

            assertThrows(IllegalArgumentException.class,
                    () -> Protocol.encodeErrorResponse(ErrorCode.UNKNOWN, tooLong));
        }
    }
}

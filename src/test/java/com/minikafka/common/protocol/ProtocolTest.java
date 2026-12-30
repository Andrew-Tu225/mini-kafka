package com.minikafka.common.protocol;

import com.minikafka.common.model.CreateTopicRequest;
import com.minikafka.common.model.FetchRequest;
import com.minikafka.common.model.ProduceRequest;
import com.minikafka.common.model.ProduceResult;
import com.minikafka.common.model.ReplicateRequest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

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
            ByteBuffer buf = ByteBuffer.allocate(Byte.BYTES + Integer.BYTES)
                    .put(Protocol.FETCH_RESPONSE)
                    .putInt(Integer.MAX_VALUE)  // message count with no messages behind it
                    .flip();

            assertThrows(IllegalArgumentException.class, () -> Protocol.decodeFetchResponse(buf));
        }
    }

    /**
     * There are no response encoders yet, so these build the response bytes by hand.
     * Replace them with round trips once encodeProduceResponse etc. exist.
     */
    @Nested
    class ResponseDecoders {

        @Test
        void produceSuccess() {
            ByteBuffer buf = ByteBuffer.allocate(Byte.BYTES + Long.BYTES + Byte.BYTES)
                    .put(Protocol.PRODUCE_RESPONSE).putLong(42L).put((byte) 0).flip();

            ProduceResult result = Protocol.decodeProduceResponse(buf);

            assertTrue(result.isSuccess());
            assertEquals(42L, result.getOffset());
            assertNull(result.getError());
        }

        @Test
        void errorResponseCarriesTheMessage() {
            byte[] error = "Unknown topic: café".getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(Byte.BYTES + Short.BYTES + error.length)
                    .put(Protocol.ERROR_RESPONSE).putShort((short) error.length).put(error).flip();

            ProduceResult result = Protocol.decodeProduceResponse(buf);

            assertFalse(result.isSuccess());
            assertEquals("Unknown topic: café", result.getError());
        }
    }
}

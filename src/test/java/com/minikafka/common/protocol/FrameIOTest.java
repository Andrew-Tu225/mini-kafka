package com.minikafka.common.protocol;

import com.minikafka.common.model.ProduceRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ByteChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Timeout(10)
class FrameIOTest {

    /** An in-memory connection that moves at most {@code chunkSize} bytes per call, like a slow network. */
    private static class FakeChannel implements ByteChannel {
        private final ByteBuffer data = ByteBuffer.allocate(1024);
        private final int chunkSize;
        private int readPosition;

        FakeChannel(int chunkSize) {
            this.chunkSize = chunkSize;
        }

        @Override
        public int write(ByteBuffer src) {
            int count = Math.min(chunkSize, src.remaining());
            for (int i = 0; i < count; i++) {
                data.put(src.get());
            }
            return count;
        }

        @Override
        public int read(ByteBuffer dst) {
            int available = data.position() - readPosition;
            if (available == 0) {
                return -1;
            }
            int count = Math.min(chunkSize, Math.min(available, dst.remaining()));
            for (int i = 0; i < count; i++) {
                dst.put(data.get(readPosition++));
            }
            return count;
        }

        @Override
        public boolean isOpen() {
            return true;
        }

        @Override
        public void close() {
        }
    }

    private static FakeChannel channelWith(ByteBuffer bytes) {
        FakeChannel channel = new FakeChannel(Integer.MAX_VALUE);
        channel.write(bytes);
        return channel;
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] result = new byte[buffer.remaining()];
        buffer.get(result);
        return result;
    }

    @Test
    void frameMovedOneByteAtATime() throws IOException {
        FakeChannel channel = new FakeChannel(1);

        FrameIO.send(channel, ByteBuffer.wrap(new byte[] {1, 2, 3, 4, 5}));

        assertArrayEquals(new byte[] {1, 2, 3, 4, 5}, bytes(FrameIO.readFrame(channel)));
    }

    @Test
    void framesStuckTogetherAreReadSeparately() throws IOException {
        FakeChannel channel = new FakeChannel(Integer.MAX_VALUE);
        FrameIO.send(channel, ByteBuffer.wrap(new byte[] {1, 2, 3}));
        FrameIO.send(channel, ByteBuffer.wrap(new byte[] {4, 5}));

        assertArrayEquals(new byte[] {1, 2, 3}, bytes(FrameIO.readFrame(channel)));
        assertArrayEquals(new byte[] {4, 5}, bytes(FrameIO.readFrame(channel)));
        assertNull(FrameIO.readFrame(channel), "closed between frames");
    }

    @Test
    void closedInsideSize() {
        FakeChannel channel = channelWith(ByteBuffer.wrap(new byte[] {0, 0}));

        assertThrows(EOFException.class, () -> FrameIO.readFrame(channel));
    }

    @Test
    void closedRightAfterSize() {
        FakeChannel channel = channelWith(ByteBuffer.allocate(4).putInt(5).flip());

        assertThrows(EOFException.class, () -> FrameIO.readFrame(channel));
    }

    @Test
    void closedInsidePayload() {
        FakeChannel channel = channelWith(ByteBuffer.allocate(6).putInt(5).put((byte) 1).put((byte) 2).flip());

        assertThrows(EOFException.class, () -> FrameIO.readFrame(channel));
    }

    @Test
    void invalidSizesAreRejected() {
        for (int size : new int[] {-1, 0, FrameIO.MAX_FRAME_SIZE + 1}) {
            FakeChannel channel = channelWith(ByteBuffer.allocate(4).putInt(size).flip());

            IOException e = assertThrows(IOException.class, () -> FrameIO.readFrame(channel));
            assertEquals("Invalid frame size: " + size, e.getMessage());
        }
    }

    @Test
    void sendRejectsPayloadsTheReceiverWouldRefuse() {
        FakeChannel channel = new FakeChannel(Integer.MAX_VALUE);

        assertThrows(IllegalArgumentException.class, () -> FrameIO.send(channel, ByteBuffer.allocate(0)));
        assertThrows(IllegalArgumentException.class,
                () -> FrameIO.send(channel, ByteBuffer.allocate(FrameIO.MAX_FRAME_SIZE + 1)));
    }

    @Test
    void produceRequestOverARealSocket() throws IOException {
        try (ServerSocketChannel server = ServerSocketChannel.open()) {
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0)); // 0 = any free port
            try (SocketChannel client = SocketChannel.open(server.getLocalAddress());
                 SocketChannel broker = server.accept()) {
                FrameIO.send(client, Protocol.encodeProduceRequest("orders", 2, new byte[] {7, 8}));
                client.shutdownOutput();

                ByteBuffer request = FrameIO.readFrame(broker);
                assertEquals(Protocol.PRODUCE, request.get());
                ProduceRequest produce = Protocol.decodeProduceRequest(request);
                assertEquals("orders", produce.getTopic());
                assertEquals(2, produce.getPartition());
                assertArrayEquals(new byte[] {7, 8}, produce.getMessage());
                assertNull(FrameIO.readFrame(broker), "client closed its side");
            }
        }
    }
}

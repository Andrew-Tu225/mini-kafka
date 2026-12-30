package com.minikafka.common.protocol;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;

/**
 * Sends and receives whole frames ({@code [4-byte size][payload]}) over a channel.
 *
 * <p>TCP is a stream of bytes with no message boundaries, so a single read or write may move only part of a frame.
 * These methods loop until the whole frame has been moved. Channels must be in blocking mode, which is the default.
 */
public final class FrameIO {

    /** The largest payload accepted, so a corrupt size can't make us allocate gigabytes. */
    public static final int MAX_FRAME_SIZE = 16 * 1024 * 1024;

    private FrameIO() {
    }

    /** Frames the payload and writes all of it. The payload must start at the type byte, as the encoders return it. */
    public static void send(WritableByteChannel channel, ByteBuffer payload) throws IOException {
        int size = payload.remaining();
        if (size == 0 || size > MAX_FRAME_SIZE) {
            throw new IllegalArgumentException("Invalid frame size: " + size);
        }
        ByteBuffer framed = Protocol.frame(payload);
        while (framed.hasRemaining()) {
            channel.write(framed);
        }
    }

    /**
     * Waits for the next frame and returns its payload, without the size and ready to read from the type byte.
     *
     * @return the payload, or null if the other side closed the connection between frames
     * @throws EOFException if the connection closed in the middle of a frame
     * @throws IOException if the size is invalid; the stream can't be trusted afterwards, so close the connection
     */
    public static ByteBuffer readFrame(ReadableByteChannel channel) throws IOException {
        ByteBuffer sizeBuffer = ByteBuffer.allocate(Integer.BYTES);
        readFully(channel, sizeBuffer);
        if (sizeBuffer.position() == 0) {
            return null;
        }
        requireFull(sizeBuffer);

        int size = sizeBuffer.flip().getInt();
        if (size <= 0 || size > MAX_FRAME_SIZE) {
            throw new IOException("Invalid frame size: " + size);
        }

        ByteBuffer payload = ByteBuffer.allocate(size);
        readFully(channel, payload);
        requireFull(payload);
        return payload.flip();
    }

    /** Reads until the buffer is full or the connection closes. */
    private static void readFully(ReadableByteChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) == -1) {
                return;
            }
        }
    }

    private static void requireFull(ByteBuffer buffer) throws EOFException {
        if (buffer.hasRemaining()) {
            throw new EOFException("Connection closed in the middle of a frame");
        }
    }
}

package io.grpc.netty;

import io.grpc.internal.WritableBuffer;
import io.grpc.internal.WritableBufferAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;

/** Reads buffers from the actual unshaded Netty transport without redefining its classes. */
public final class PrefixWritableBufferProbe {
    /** Prevents construction of this fixture helper. */
    private PrefixWritableBufferProbe() {
    }

    /**
     * Creates the actual transport allocator.
     *
     * @return the upstream Netty allocator
     */
    public static WritableBufferAllocator allocator() {
        return new NettyWritableBufferAllocator(UnpooledByteBufAllocator.DEFAULT);
    }

    /**
     * Returns the actual transport buffer class for provider verification.
     *
     * @return the upstream class
     */
    public static Class<?> providerClass() {
        return NettyWritableBuffer.class;
    }

    /**
     * Copies one delivered buffer without advancing its indices.
     *
     * @param buffer delivered buffer
     * @return the currently readable bytes
     */
    public static byte[] bytes(WritableBuffer buffer) {
        if (buffer.getClass() != NettyWritableBuffer.class) {
            throw new AssertionError("Unexpected transport buffer class");
        }
        ByteBuf bytes = ((NettyWritableBuffer) buffer).bytebuf();
        byte[] result = new byte[bytes.readableBytes()];
        bytes.getBytes(bytes.readerIndex(), result);
        return result;
    }
}

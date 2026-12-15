package com.aliyun.datahub.client.impl.batch.header;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchType;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class BatchHeaderV0 extends BatchHeader {
    private final static int BATCH_HEADER_SIZE = 26;
    private static final ThreadLocal<ByteBuffer> BYTE_BUFFER = ThreadLocal.withInitial(() -> ByteBuffer.allocate(BATCH_HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN));

    public BatchHeaderV0() {
        version = 0;
        dataOffset = BATCH_HEADER_SIZE;
        setDataType(BatchType.BINARY);
    }

    @Override
    public byte[] serialize() {
        ByteBuffer byteBuffer = BYTE_BUFFER.get();
        byteBuffer.clear();
        byteBuffer.put(MAGIC_NUMBER);
        byteBuffer.putInt(version);
        byteBuffer.putInt(length);
        byteBuffer.putInt(rawDataSize);
        byteBuffer.putInt(crc32);
        byteBuffer.putShort(attributes);
        byteBuffer.putInt(recordCount);
        return byteBuffer.array();
    }

    @Override
    public void deserialize(byte[] bytes) {
        ByteBuffer byteBuffer = BYTE_BUFFER.get();
        ByteArrayInputStream input = new ByteArrayInputStream(bytes);
        byte[] buffer = new byte[BATCH_HEADER_SIZE];
        int len = input.read(buffer, 0, BATCH_HEADER_SIZE);
        if (len < BATCH_HEADER_SIZE) {
            throw new DatahubClientException("read batch header fail");
        }
        byteBuffer.clear();
        byteBuffer.put(buffer);
        byteBuffer.flip();

        byteBuffer.getInt(); // magic
        byteBuffer.getInt(); // version
        length = byteBuffer.getInt();
        rawDataSize = byteBuffer.getInt();
        crc32 = byteBuffer.getInt();
        attributes = byteBuffer.getShort();
        recordCount = byteBuffer.getInt();
    }

    @Override
    public int getHeaderSize() {
        return BATCH_HEADER_SIZE;
    }
}

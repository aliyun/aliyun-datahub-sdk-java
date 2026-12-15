package com.aliyun.datahub.client.impl.batch.header;

import com.aliyun.datahub.client.exception.DatahubClientException;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class BatchHeaderV1 extends BatchHeader {
    private final static int BATCH_HEADER_SIZE = 36;
    private final static int BATCH_HEADER_V1_ADD_SCHEMA_COLUMN_SIZE = BATCH_HEADER_SIZE + 4;// + schemaColumnNum(int32)

    private static final ThreadLocal<ByteBuffer> BYTE_BUFFER = ThreadLocal.withInitial(() -> ByteBuffer.allocate(BATCH_HEADER_V1_ADD_SCHEMA_COLUMN_SIZE).order(ByteOrder.LITTLE_ENDIAN));

    public BatchHeaderV1() {
        version = 1;
        dataOffset = BATCH_HEADER_V1_ADD_SCHEMA_COLUMN_SIZE;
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
        byteBuffer.putShort(dataType);
        byteBuffer.putInt(schemaVersion);
        byteBuffer.putInt(dataOffset);
        byteBuffer.putInt(recordCount);
        byteBuffer.putInt(schemaColumnNum);
        return byteBuffer.array();
    }

    @Override
    public void deserialize(byte[] bytes) {
        if (bytes.length < BATCH_HEADER_SIZE) {
            throw new DatahubClientException("read batch header fail");
        }

        ByteBuffer byteBuffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byteBuffer.getInt(); // magic
        byteBuffer.getInt(); // version
        length = byteBuffer.getInt();
        rawDataSize = byteBuffer.getInt();
        crc32 = byteBuffer.getInt();
        attributes = byteBuffer.getShort();
        dataType = byteBuffer.getShort();
        schemaVersion = byteBuffer.getInt();
        dataOffset = byteBuffer.getInt();
        recordCount = byteBuffer.getInt();

        if (dataOffset > bytes.length) {
            throw new DatahubClientException("remain buffer is not enough, need:" + dataOffset + ", real:" + bytes.length);
        }

        if (dataOffset >= BATCH_HEADER_V1_ADD_SCHEMA_COLUMN_SIZE) {
            schemaColumnNum = byteBuffer.getInt();
        }
    }

    @Override
    public int getHeaderSize() {
        return dataOffset;
    }
}

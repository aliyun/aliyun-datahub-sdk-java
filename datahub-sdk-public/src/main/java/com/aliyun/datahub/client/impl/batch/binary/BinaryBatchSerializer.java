package com.aliyun.datahub.client.impl.batch.binary;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchSerializer;
import com.aliyun.datahub.client.impl.batch.header.BatchHeader;
import com.aliyun.datahub.client.impl.batch.header.BatchHeaderV0;
import com.aliyun.datahub.client.model.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class BinaryBatchSerializer extends BatchSerializer {
    private final static Logger LOGGER = LoggerFactory.getLogger(BinaryBatchSerializer.class);

    private int schemaVersion;

    @Override
    public byte[] serializeRecord(List<RecordEntry> recordList) {
        try {
            List<BinaryRecord> binaryRecords = convertRecord(recordList);
            return serializeBinaryRecord(binaryRecords);
        } catch (Exception e) {
            LOGGER.error("Serialize binary record failed", e);
            throw new DatahubClientException(e.getMessage());
        }
    }

    @Override
    public BatchHeader getHeader() {
        return new BatchHeaderV0();
    }

    public List<BinaryRecord> convertRecord(List<RecordEntry> recordList) {
        RecordSchema recordSchema = getRecordSchema(recordList.get(0));
        schemaVersion = getSchemaVersion(recordSchema);
        List<BinaryRecord> binaryRecords = new ArrayList<>(recordList.size());

        for (RecordEntry entry : recordList) {
            binaryRecords.add(convertToBinaryRecord(entry));
        }
        return binaryRecords;
    }

    private BinaryRecord convertToBinaryRecord(RecordEntry entry) {
        RecordData recordData = entry.getRecordData();
        BinaryRecord record;
        if (recordData instanceof TupleRecordData) {
            record = convertTupleToBinaryRecord((TupleRecordData) (entry.getRecordData()));
        } else {
            record = convertBlobToBinaryRecord((BlobRecordData) (entry.getRecordData()));
        }

        if (entry.getAttributes() != null) {
            for (Map.Entry<String, String> item : entry.getAttributes().entrySet()) {
                record.addAttribute(item.getKey(), item.getValue());
            }
        }

        return record;
    }

    private BinaryRecord convertTupleToBinaryRecord(TupleRecordData data) {
        BinaryRecord record = new BinaryRecord(data.getRecordSchema(), schemaVersion);
        for (int i = 0; i < data.getRecordSchema().getFields().size(); ++i) {
            Object value = data.getField(i);
            if (value != null) {
                record.setField(i, value);
            }
        }
        return record;
    }

    private static BinaryRecord convertBlobToBinaryRecord(BlobRecordData data) {
        BinaryRecord record = new BinaryRecord(null, -1);
        record.setField(0, data.getData());
        return record;
    }

    private byte[] serializeBinaryRecord(List<BinaryRecord> binaryRecords) throws IOException {
        int size = 0;
        for (BinaryRecord record : binaryRecords) {
            size += record.getRecordSize();
        }

        ByteArrayOutputStream output = new ByteArrayOutputStream(size);
        for (BinaryRecord record : binaryRecords) {
            record.serialize(output);
        }
        return output.toByteArray();
    }
}

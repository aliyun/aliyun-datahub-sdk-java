package com.aliyun.datahub.client.impl.batch.binary;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchDeserializer;
import com.aliyun.datahub.client.impl.batch.header.BatchHeader;
import com.aliyun.datahub.client.model.BlobRecordData;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.TupleRecordData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

public class BinaryBatchDeserializer extends BatchDeserializer {
    private final static Logger LOGGER = LoggerFactory.getLogger(BinaryBatchDeserializer.class);

    @Override
    public List<RecordEntry> deserializeRecord(InputStream inputStream, BatchHeader header) {
        try {
            List<BinaryRecord> binaryRecords = deserializeBinaryRecord(inputStream, header.getRecordCount());
            return convertRecord(binaryRecords);
        } catch (IOException e) {
            LOGGER.error("Deserialize binary record failed", e);
            throw new DatahubClientException(e.getMessage());
        }
    }

    private List<BinaryRecord> deserializeBinaryRecord(InputStream inputStream, int recordCount) throws IOException {
        List<BinaryRecord> binaryRecords = new ArrayList<>(recordCount);
        for (int index = 0; index < recordCount; ++index) {
            BinaryRecord binaryRecord = parseBinaryRecord(inputStream);
            binaryRecords.add(binaryRecord);
        }
        return binaryRecords;
    }

    private BinaryRecord parseBinaryRecord(InputStream input) throws IOException {
        int left = input.available();
        input.mark(0);

        BinaryRecord.RecordHeader header = BinaryRecord.RecordHeader.parseFrom(input);
        if (left < header.getTotalSize()) {
            throw new DatahubClientException("Check record header length fail");
        }

        RecordSchema schema = getSchema(header.getSchemaVersion(), 0);

        input.reset();
        byte[] bytes = new byte[header.getTotalSize()];
        int length = input.read(bytes, 0, header.getTotalSize());
        if (length != header.getTotalSize()) {
            throw new DatahubClientException("Check record total size fail");
        }

        return new BinaryRecord(bytes, header, schema, header.getSchemaVersion());
    }

    public List<RecordEntry> convertRecord(List<BinaryRecord> binaryRecords) {
        List<RecordEntry> recordEntryList = new ArrayList<>(binaryRecords.size());
        for (int idx = 0; idx < binaryRecords.size(); ++idx) {
            BinaryRecord binaryRecord = binaryRecords.get(idx);
            RecordEntry recordEntry = convertToRecordEntry(binaryRecord, binaryRecord.getSchema());
            recordEntry.innerSetSegmentInfo(binaryRecord.getSchemaVersionId(), binaryRecords.size(), idx);
            recordEntryList.add(recordEntry);
        }
        return recordEntryList;
    }

    private RecordEntry convertToRecordEntry(BinaryRecord binaryRecord, RecordSchema schema) {
        RecordEntry record = new RecordEntry();

        record.setAttributes(binaryRecord.getAttrMap());
        if (schema != null) {
            TupleRecordData data = new TupleRecordData(schema);
            for (int i = 0; i < schema.getFields().size(); ++i) {
                data.setField(i, binaryRecord.getField(i));
            }
            record.setRecordData(data);
        } else {
            byte[] bytes = (byte[]) binaryRecord.getField(0);
            BlobRecordData data = new BlobRecordData(bytes);
            record.setRecordData(data);
        }
        return record;
    }
}

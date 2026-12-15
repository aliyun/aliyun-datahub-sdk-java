package com.aliyun.datahub.client.impl.batch.avro;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchConstants;
import com.aliyun.datahub.client.impl.batch.BatchDeserializer;
import com.aliyun.datahub.client.impl.batch.header.BatchHeader;
import com.aliyun.datahub.client.model.ArrayTypeInfo;
import com.aliyun.datahub.client.model.BlobRecordData;
import com.aliyun.datahub.client.model.MapTypeInfo;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.StructData;
import com.aliyun.datahub.client.model.StructTypeInfo;
import com.aliyun.datahub.client.model.TupleRecordData;
import com.aliyun.datahub.client.model.TypeInfo;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.util.Utf8;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class AvroDeserializer extends BatchDeserializer {
    private final static Logger LOGGER = LoggerFactory.getLogger(AvroDeserializer.class);

    @Override
    public List<RecordEntry> deserializeRecord(InputStream inputStream, BatchHeader header) {
        try {
            List<GenericRecord> genericRecordList = deserializeAvroRecord(inputStream, header);
            return convertRecord(genericRecordList, header);
        } catch (Exception e) {
            LOGGER.error("Deserialize avro record failed", e);
            throw new DatahubClientException(e.getMessage());
        }
    }

    private List<GenericRecord> deserializeAvroRecord(InputStream inputStream, BatchHeader header) throws IOException {
        RecordSchema dhSchema = getSchema(header.getSchemaVersion(), header.getSchemaColumnNum());
        Schema avroSchema = AvroSchemaCache.getSchema(dhSchema);

        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(inputStream, null);
        DatumReader<GenericRecord> datumReader = new GenericDatumReader<>(avroSchema);

        List<GenericRecord> recordList = new ArrayList<>(header.getRecordCount());
        while (!decoder.isEnd()) {
            GenericRecord record = new GenericData.Record(avroSchema);
            datumReader.read(record, decoder);
            recordList.add(record);
        }
        return recordList;
    }

    public List<RecordEntry> convertRecord(List<GenericRecord> genericRecordList, BatchHeader header) {
        RecordSchema dhSchema = getSchema(header.getSchemaVersion(), header.getSchemaColumnNum());
        List<RecordEntry> recordEntryList = new ArrayList<>(genericRecordList.size());
        for (int idx = 0; idx < genericRecordList.size(); ++idx) {
            RecordEntry entry = new RecordEntry();
            GenericRecord record = genericRecordList.get(idx);
            if (dhSchema != null) {
                TupleRecordData data = new TupleRecordData(dhSchema);
                setColumnValue(record, data);
                entry.setRecordData(data);
            } else {
                ByteBuffer buffer = (ByteBuffer) record.get(BatchConstants.BLOB_COLUMN_NAME);
                entry.setRecordData(new BlobRecordData((buffer.array())));
            }

            Map<Utf8, Utf8> attrs = (Map<Utf8, Utf8>) record.get(BatchConstants.ATTRIBUTE_COLUMN_NAME);

            if (attrs != null && !attrs.isEmpty()) {
                for (Map.Entry<Utf8, Utf8> me : attrs.entrySet()) {
                    entry.addAttribute(me.getKey().toString(), me.getValue().toString());
                }
            }

            // 因为binary的反序列化schemaVersion可能不一致，所以这个需要放到子类中
            // 如果可以保证binary中的schemaVersion全部一致，这个逻辑可以放到基类中
            entry.innerSetSegmentInfo(header.getSchemaVersion(), genericRecordList.size(), idx);
            recordEntryList.add(entry);
        }
        return recordEntryList;
    }

    private Object getColumnValue(TypeInfo typeInfo, Object obj) {
        switch (typeInfo.getType()) {
            case TINYINT:
                return ((Integer) obj).byteValue();
            case SMALLINT:
                return ((Integer) obj).shortValue();
            case STRING:
            case JSON:
                // org.apache.avro.util.Utf8 => String
                return obj.toString();
            case DECIMAL:
                // avro的decimal需要设置精度，而DataHub全部都是按String处理的，所以把decimal转为String来处理
                return new BigDecimal(obj.toString());
            case ARRAY: {
                GenericData.Array array = (GenericData.Array) obj;
                List<Object> arrayData = new ArrayList<>(array.size());
                if (array.isEmpty()) {
                    return arrayData;
                }

                ArrayTypeInfo arrayTypeInfo = (ArrayTypeInfo) typeInfo;
                for (Object item : array) {
                    arrayData.add(getColumnValue(arrayTypeInfo.getElementType(), item));
                }
                return arrayData;
            }
            case MAP: {
                Map<Utf8, Object> map = (Map<Utf8, Object>) obj;
                Map<String, Object> mapData = new java.util.HashMap<>(map.size());
                if (map.isEmpty()) {
                    return mapData;
                }

                MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
                for (Map.Entry<Utf8, Object> entry : map.entrySet()) {
                    mapData.put(entry.getKey().toString(), getColumnValue(mapTypeInfo.getValueType(), entry.getValue()));
                }
                return mapData;
            }
            case STRUCT: {
                GenericRecord record = (GenericRecord) obj;
                StructTypeInfo structTypeInfo = (StructTypeInfo) typeInfo;
                StructData structData = new StructData(structTypeInfo);

                for (int idx = 0; idx < structTypeInfo.getFieldTypes().size(); ++idx) {
                    if (record.get(idx) != null) {
                        structData.setValue(idx, getColumnValue(structTypeInfo.getFieldTypes().get(idx), record.get(idx)));
                    }
                }

                return structData;
            }
        }
        return obj;
    }

    private void setColumnValue(GenericRecord record, TupleRecordData data) {
        for (int idx = 0; idx < data.getRecordSchema().getFields().size(); ++idx) {
            Object obj = record.get(idx);
            if (obj == null) {
                continue;
            }

            Object value = getColumnValue(data.getRecordSchema().getField(idx).getTypeInfo(), obj);
            data.setField(idx, value);
        }
    }
}

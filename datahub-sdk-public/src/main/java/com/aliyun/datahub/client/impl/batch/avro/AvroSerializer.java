package com.aliyun.datahub.client.impl.batch.avro;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchConstants;
import com.aliyun.datahub.client.impl.batch.BatchSerializer;
import com.aliyun.datahub.client.impl.batch.BatchType;
import com.aliyun.datahub.client.impl.batch.BatchUtils;
import com.aliyun.datahub.client.impl.batch.header.BatchHeader;
import com.aliyun.datahub.client.impl.batch.header.BatchHeaderV1;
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
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.util.Utf8;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AvroSerializer extends BatchSerializer {
    private final static Logger LOGGER = LoggerFactory.getLogger(AvroSerializer.class);

    @Override
    public byte[] serializeRecord(List<RecordEntry> recordEntryList) {
        try {
            List<GenericRecord> genericRecordList = convertRecord(recordEntryList);
            return serializeAvroRecord(genericRecordList);
        } catch (Exception e) {
            LOGGER.error("Serialize avro record failed", e);
            throw new DatahubClientException(e.getMessage());
        }
    }

    @Override
    protected BatchHeader getHeader() {
        BatchHeaderV1 header = new BatchHeaderV1();
        header.setDataType(BatchType.AVRO);
        return header;
    }

    public List<GenericRecord> convertRecord(List<RecordEntry> recordEntryList) {
        RecordSchema recordSchema = getRecordSchema(recordEntryList.get(0));
        Schema avroSchema = AvroSchemaCache.getSchema(recordSchema);
        List<GenericRecord> genericRecordList = new ArrayList<>(recordEntryList.size());
        for (RecordEntry recordEntry : recordEntryList) {
            GenericRecord record = new GenericData.Record(avroSchema);

            if (recordEntry.getRecordData() instanceof TupleRecordData) {
                setColumnValue((TupleRecordData) recordEntry.getRecordData(), record);
            } else {
                BlobRecordData data = (BlobRecordData) recordEntry.getRecordData();
                ByteBuffer buffer = ByteBuffer.wrap(data.getData());
                record.put(BatchConstants.BLOB_COLUMN_NAME, buffer);
            }

            setAttribute(recordEntry.getAttributes(), record);
            genericRecordList.add(record);
        }
        return genericRecordList;
    }

    private Object getAvroValue(TypeInfo typeInfo, Schema avroSchema, Object obj) {
        // union表示为允许为null的列，默认第一列是NULL，第二列是真实类型
        if (avroSchema.isUnion()) {
            avroSchema = avroSchema.getTypes().get(1);
        }

        switch (typeInfo.getType()) {
            case BOOLEAN:
                return obj;
            case TINYINT:
            case SMALLINT:
            case INTEGER:
                return BatchUtils.getIntValue(obj);
            case BIGINT:
            case TIMESTAMP:
                return BatchUtils.getLongValue(obj);
            case FLOAT:
                return BatchUtils.getFloatValue(obj);
            case DOUBLE:
                return BatchUtils.getDoubleValue(obj);
            case STRING:
            case JSON:
                return new Utf8(obj.toString());
            case DECIMAL:
                return new Utf8(((BigDecimal) obj).toPlainString());
            case ARRAY: {
                ArrayTypeInfo arrayTypeInfo = (ArrayTypeInfo) typeInfo;
                List<Object> items = (List<Object>) obj;
                GenericData.Array avroItems = new GenericData.Array(items.size(), avroSchema);
                for (int idx = 0; idx < items.size(); ++idx) {
                    Object avroValue = getAvroValue(arrayTypeInfo.getElementType(), avroSchema.getElementType(), items.get(idx));
                    avroItems.add(idx, avroValue);
                }
                return avroItems;
            }
            case MAP: {
                MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
                Map<String, Object> map = (Map<String, Object>) obj;
                Map<Utf8, Object> avroMap = new HashMap<>();
                for (Map.Entry<String, Object> entry : map.entrySet()) {
                    Object avroValue = getAvroValue(mapTypeInfo.getValueType(), avroSchema.getValueType(), entry.getValue());
                    avroMap.put(new Utf8(entry.getKey()), avroValue);
                }
                return avroMap;
            }
            case STRUCT: {
                StructTypeInfo structTypeInfo = (StructTypeInfo) typeInfo;
                StructData structData = (StructData) obj;
                GenericData.Record avroRecord = new GenericData.Record(avroSchema);
                for (int idx = 0; idx < structTypeInfo.getFieldTypes().size(); ++idx) {
                    TypeInfo fieldTypeInfo = structTypeInfo.getFieldTypes().get(idx);
                    Object fieldValue = structData.getValue(idx);
                    if (fieldValue != null) {
                        Object avroValue = getAvroValue(fieldTypeInfo, avroSchema.getFields().get(idx).schema(), fieldValue);
                        avroRecord.put(idx, avroValue);
                    }
                }
                return avroRecord;
            }
            default:
                throw new DatahubClientException("Unsupported type " + typeInfo.getTypeName());
        }
    }

    private void setColumnValue(TupleRecordData data, GenericRecord record) {
        for (int idx = 0; idx < data.getRecordSchema().getFields().size(); ++idx) {
            Object obj = data.getField(idx);
            if (obj == null) {
                continue;
            }

            TypeInfo subType = data.getRecordSchema().getField(idx).getTypeInfo();
            Schema subSchema = record.getSchema().getFields().get(idx).schema();
            record.put(idx, getAvroValue(subType, subSchema, obj));
        }
    }

    private void setAttribute(Map<String, String> attrs, GenericRecord record) {
        if (attrs != null && !attrs.isEmpty()) {
            Map<Utf8, Utf8> avroAttrs = new HashMap<>(attrs.size());
            for (Map.Entry<String, String> entry : attrs.entrySet()) {
                avroAttrs.put(new Utf8(entry.getKey()), new Utf8(entry.getValue()));
            }
            record.put(BatchConstants.ATTRIBUTE_COLUMN_NAME, avroAttrs);
        }
    }

    private byte[] serializeAvroRecord(List<GenericRecord> recordList) throws IOException {
        DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<GenericRecord>(recordList.get(0).getSchema());
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        Encoder encoder = EncoderFactory.get().binaryEncoder(outputStream, null);

        for (GenericRecord record : recordList) {
            datumWriter.write(record, encoder);
        }

        encoder.flush();
        return outputStream.toByteArray();
    }
}

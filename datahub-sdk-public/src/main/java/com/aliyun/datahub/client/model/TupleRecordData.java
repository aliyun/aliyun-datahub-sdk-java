package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.exception.InvalidParameterException;
import com.aliyun.datahub.client.exception.MalformedRecordException;
import com.aliyun.datahub.client.util.FormatUtils;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Map;

public class TupleRecordData extends RecordData {
    private BitSet notNullFields;
    /**
     * Record schema of the TUPLE topic.
     */
    private RecordSchema recordSchema;

    /**
     * Object value which used to store TUPLE data.
     * The value has different type according to schema. For instance, BIGINT type stores as java.lang.Integer or java.lang.Long
     */
    private Object[] values;

    public TupleRecordData(RecordSchema recordSchema) {
        initData(recordSchema);
    }

    private void initData(RecordSchema schema) {
        this.recordSchema = schema;
        this.values = new Object[recordSchema.getFields().size()];
        notNullFields = new BitSet(recordSchema.getFields().size());
    }

    public void setField(String name, Object value) {
        int index = recordSchema.getFieldIndex(name);
        setField(index, value);
    }

    public void setField(int index, Object value) {
        if (index >= recordSchema.getFields().size()) {
            throw new InvalidParameterException("Field index out of range");
        }

        Field field = recordSchema.getFields().get(index);
        if (!isFieldValid(field, value)) {
            throw new InvalidParameterException("Field [" + index + "] value is not consistent with schema, field type:" + field.getType() + ", value type: " + value.getClass().getName());
        }
        values[index] = value;
        notNullFields.set(index);
    }

    public Object getField(String name) {
        int index = recordSchema.getFieldIndex(name);
        return getField(index);
    }

    public Object getField(int index) {
        if (index < values.length) {
            return values[index];
        }
        return null;
    }

    public RecordSchema getRecordSchema() {
        return recordSchema;
    }

    @Override
    public String toString() {
        return  Arrays.toString(values);
    }

    private boolean isFieldValid(Field field, Object value) {
        if (value == null) {
            if (field.isAllowNull()) {
                return true;
            }
            throw new InvalidParameterException("field: " + field.getName() + " not allow null");
        }

        return FormatUtils.checkValue(field.getTypeInfo(), value);
    }

    @Override
    public int getDataSize() {
        int dataSize = 0;
        for (int index = 0; index < recordSchema.getFields().size(); ++index) {
            Field field = recordSchema.getField(index);
            Object value = values[index];
            dataSize += calculateDataSize(field.getTypeInfo(), value);
        }
        return dataSize;
    }

    private int calculateDataSize(TypeInfo typeInfo, Object value) {
        if (value == null) {
            return 0;
        }

        int res = 0;
        switch (typeInfo.getType()) {
            case STRING:
            case JSON:
                res = ((String) value).length();
                break;
            case DECIMAL:
                res = value.toString().length();
                break;
            case ARRAY: {
                ArrayTypeInfo arrayTypeInfo = (ArrayTypeInfo) typeInfo;
                List array = (List) value;
                for (Object item : array) {
                    res += calculateDataSize(arrayTypeInfo.getElementType(), item);
                }
                break;
            }
            case MAP: {
                MapTypeInfo mapTypeInfo = (MapTypeInfo) typeInfo;
                Map<String, Object> map = (Map<String, Object>) value;
                for (Map.Entry<String, Object> entry : map.entrySet()) {
                    res += entry.getKey().length();
                    res += calculateDataSize(mapTypeInfo.getValueType(), entry.getValue());
                }
                break;
            }
            case STRUCT: {
                StructData data = (StructData) value;
                for (int idx = 0; idx < data.getTypeInfo().getFieldTypes().size(); ++idx) {
                    res += calculateDataSize(data.getTypeInfo().getFieldTypes().get(idx), data.getValue(idx));
                }
                break;
            }
            default:
                res = 8; // 64bit
                break;
        }
        return res;
    }

    // ************* internal use *************
    private int internalIndex = 0;
    private String[] internalAuxValues;

    public TupleRecordData(int valueSize) {
        internalAuxValues = new String[valueSize];
    }

    public void internalAddValue(String value) {
        internalAuxValues[internalIndex] = value;
        ++internalIndex;
    }

    public void internalConvertAuxValues(RecordSchema schema) throws DatahubClientException {
        initData(schema);

        List<Field> fields = schema.getFields();
        for (int i = 0; i < fields.size() && i < internalAuxValues.length; ++i) {
            Field field = fields.get(i);
            String obj = internalAuxValues[i];

            if (obj == null) {
                if (field.isAllowNull()) {
                    continue;
                }
                throw new MalformedRecordException("Field: " + field.getName() + " not allow null");
            }

            try {
                notNullFields.set(i);
                switch (field.getType()) {
                    case BOOLEAN: {
                        if (!"true".equalsIgnoreCase(obj) && !"false".equalsIgnoreCase(obj)) {
                            throw new MalformedRecordException("Invalid boolean value: " + obj);
                        }
                        values[i] = Boolean.parseBoolean(obj);
                    }
                    break;
                    case DOUBLE:
                        values[i] = Double.parseDouble(obj);
                        break;
                    case STRING:
                    case JSON:
                        values[i] = obj;
                        break;
                    case BIGINT:
                    case TIMESTAMP:
                        values[i] = Long.parseLong(obj);
                        break;
                    case DECIMAL:
                        values[i] = new BigDecimal(obj);
                        break;
                    case TINYINT:
                        values[i] = Byte.parseByte(obj);
                        break;
                    case SMALLINT:
                        values[i] = Short.parseShort(obj);
                        break;
                    case INTEGER:
                        values[i] = Integer.parseInt(obj);
                        break;
                    case FLOAT:
                        values[i] = Float.parseFloat(obj);
                        break;
                }
            } catch (NumberFormatException e) {
                throw new MalformedRecordException("Invalid type cast. type: " + field.getType().name() + ", value:" + obj);
            }
        }

    }

    public void checkIfNotNullFieldSet() {
        BitSet tmp = (BitSet) notNullFields.clone();
        tmp.and(recordSchema.getNotNullFields());
        tmp.xor(recordSchema.getNotNullFields());
        int index = tmp.nextSetBit(0);
        if (index != -1) {
            throw new InvalidParameterException("Field " + recordSchema.getField(index).getName() + " is not allow null");
        }
    }

    // ************* internal use *************
}

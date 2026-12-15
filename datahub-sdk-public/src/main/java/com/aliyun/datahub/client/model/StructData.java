package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.InvalidParameterException;

public class StructData {
    private final StructTypeInfo typeInfo;
    private final Object[] values;

    public StructData(StructTypeInfo typeInfo) {
        this.typeInfo = typeInfo;
        this.values = new Object[typeInfo.getFieldTypes().size()];
    }

    public StructTypeInfo getTypeInfo() {
        return typeInfo;
    }

    public Object[] getValues() {
        return values;
    }

    public void setValue(int index, Object value) {
        checkIndex(index);
        values[index] = value;
    }

    public void setValue(String fieldName, Object value) {
        int index = typeInfo.getFieldIndex(fieldName);
        values[index] = value;
    }

    public Object getValue(int index) {
        checkIndex(index);
        return values[index];
    }

    public Object getValue(String fieldName) {
        int index = typeInfo.getFieldIndex(fieldName);
        return values[index];
    }

    private void checkIndex(int index) {
        if (index >= values.length) {
            throw new InvalidParameterException("Index out of range, max: " + values.length + ", real: " + index);
        }

        if (index < 0) {
            throw new InvalidParameterException("Invalid index: " + index);
        }
    }

    @Override
    public String toString() {
        String str = "{";
        for (int i = 0; i < values.length; i++) {
            str += typeInfo.getFieldNames().get(i);
            str += ":";
            str += values[i] == null ? "null" : values[i].toString();
            if (i != values.length - 1) {
                str += ",";
            }
        }
        str += "}";
        return str;
    }
}

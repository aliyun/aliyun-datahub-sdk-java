package com.aliyun.datahub.client.model;

public abstract class TypeInfo {
    public abstract String getTypeName();

    public abstract FieldType getType();

    @Override
    public String toString() {
        return getTypeName();
    }
}

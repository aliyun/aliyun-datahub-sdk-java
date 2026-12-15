package com.aliyun.datahub.client.model;

import java.util.Objects;

public class MapTypeInfo extends TypeInfo {
    private final TypeInfo keyType = TypeInfoFactory.STRING;
    private final TypeInfo valueType;

    public MapTypeInfo(TypeInfo valueType) {
        this.valueType = valueType;
    }

    public TypeInfo getKeyType() {
        return keyType;
    }

    public TypeInfo getValueType() {
        return valueType;
    }

    @Override
    public String getTypeName() {
        return String.format("MAP<%s,%s>", keyType.getTypeName(), valueType.getTypeName());
    }

    @Override
    public FieldType getType() {
        return FieldType.MAP;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof MapTypeInfo)) return false;
        MapTypeInfo that = (MapTypeInfo) o;
        return Objects.equals(keyType, that.keyType) && Objects.equals(valueType, that.valueType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(keyType, valueType);
    }
}

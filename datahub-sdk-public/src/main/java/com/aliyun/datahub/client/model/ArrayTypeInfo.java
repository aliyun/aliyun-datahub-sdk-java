package com.aliyun.datahub.client.model;

import java.util.Objects;

public class ArrayTypeInfo extends TypeInfo {
    private final TypeInfo elementType;

    public ArrayTypeInfo(TypeInfo type) {
        this.elementType = type;
    }

    public TypeInfo getElementType() {
        return elementType;
    }

    @Override
    public String getTypeName() {
        return String.format("ARRAY<%s>", elementType.getTypeName());
    }

    @Override
    public FieldType getType() {
        return FieldType.ARRAY;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ArrayTypeInfo)) return false;
        ArrayTypeInfo that = (ArrayTypeInfo) o;
        return Objects.equals(elementType, that.elementType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(elementType);
    }
}

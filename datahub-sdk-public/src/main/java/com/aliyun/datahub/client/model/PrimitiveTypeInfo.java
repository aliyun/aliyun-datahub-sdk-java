package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.InvalidParameterException;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

public class PrimitiveTypeInfo extends TypeInfo {
    private static final Set<FieldType> VALID_TYPE = new HashSet<>(Arrays.asList(FieldType.BOOLEAN,
            FieldType.TINYINT, FieldType.SMALLINT, FieldType.INTEGER, FieldType.BIGINT,
            FieldType.TIMESTAMP, FieldType.FLOAT, FieldType.DOUBLE, FieldType.STRING,
            FieldType.DECIMAL, FieldType.JSON));

    private final FieldType type;

    public PrimitiveTypeInfo(FieldType type) {
        if (!VALID_TYPE.contains(type)) {
            throw new InvalidParameterException("Invalid primitive type:" + type.name());
        }
        this.type = type;
    }

    @Override
    public String getTypeName() {
        return type.name().toUpperCase();
    }

    @Override
    public FieldType getType() {
        return type;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof PrimitiveTypeInfo)) return false;
        PrimitiveTypeInfo that = (PrimitiveTypeInfo) o;
        return type == that.type;
    }

    @Override
    public int hashCode() {
        return Objects.hash(type);
    }
}

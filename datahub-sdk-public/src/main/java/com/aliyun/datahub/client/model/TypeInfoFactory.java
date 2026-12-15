package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.InvalidParameterException;

import java.util.HashMap;
import java.util.List;

public class TypeInfoFactory {
    private TypeInfoFactory() {
    }

    public static final PrimitiveTypeInfo BIGINT = new PrimitiveTypeInfo(FieldType.BIGINT);
    public static final PrimitiveTypeInfo DOUBLE = new PrimitiveTypeInfo(FieldType.DOUBLE);
    public static final PrimitiveTypeInfo BOOLEAN = new PrimitiveTypeInfo(FieldType.BOOLEAN);
    public static final PrimitiveTypeInfo TIMESTAMP = new PrimitiveTypeInfo(FieldType.TIMESTAMP);
    public static final PrimitiveTypeInfo STRING = new PrimitiveTypeInfo(FieldType.STRING);
    public static final PrimitiveTypeInfo JSON = new PrimitiveTypeInfo(FieldType.JSON);
    public static final PrimitiveTypeInfo DECIMAL = new PrimitiveTypeInfo(FieldType.DECIMAL);
    public static final PrimitiveTypeInfo INTEGER = new PrimitiveTypeInfo(FieldType.INTEGER);
    public static final PrimitiveTypeInfo FLOAT = new PrimitiveTypeInfo(FieldType.FLOAT);
    public static final PrimitiveTypeInfo TINYINT = new PrimitiveTypeInfo(FieldType.TINYINT);
    public static final PrimitiveTypeInfo SMALLINT = new PrimitiveTypeInfo(FieldType.SMALLINT);

    public static PrimitiveTypeInfo getPrimitiveTypeInfo(FieldType type) {
        return new PrimitiveTypeInfo(type);
    }

    public static ArrayTypeInfo getArrayTypeInfo(TypeInfo elementType) {
        return new ArrayTypeInfo(elementType);
    }

    public static MapTypeInfo getMapTypeInfo(TypeInfo valueType) {
        return new MapTypeInfo(valueType);
    }

    public static StructTypeInfo getStructTypeInfo(List<String> fieldNames, List<TypeInfo> fieldTypes) {
        if (fieldTypes.size() != fieldNames.size()) {
            throw new InvalidParameterException("FieldNames and fieldTypes size not match, fieldNames: "
                                                        + fieldNames.size() + ", filedTypes: " + fieldTypes.size());
        }
        return new StructTypeInfo(fieldNames, fieldTypes);
    }
}

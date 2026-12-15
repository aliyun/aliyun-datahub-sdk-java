package com.aliyun.datahub.client.model;

import com.aliyun.datahub.client.exception.InvalidParameterException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class StructTypeInfo extends TypeInfo {
    private final List<String> fieldNames;
    private final List<TypeInfo> fieldTypes;
    private final Map<String, Integer> indexMap = new HashMap<>();

    public StructTypeInfo(List<String> fieldNames, List<TypeInfo> fieldTypes) {
        this.fieldNames = fieldNames;
        this.fieldTypes = fieldTypes;
        for (int i = 0; i < fieldNames.size(); i++) {
            indexMap.put(fieldNames.get(i), i);
        }
    }

    public StructTypeInfo() {
        this.fieldNames = new ArrayList<>();
        this.fieldTypes = new ArrayList<>();
    }

    public void addFieldType(String name, TypeInfo typeInfo) {
        fieldNames.add(name);
        fieldTypes.add(typeInfo);
        indexMap.put(name, fieldTypes.size() - 1);
    }

    public List<String> getFieldNames() {
        return fieldNames;
    }

    public List<TypeInfo> getFieldTypes() {
        return fieldTypes;
    }

    public int getFieldIndex(String fieldName) {
        Integer idx = indexMap.get(fieldName);
        if (idx == null) {
            throw new InvalidParameterException("Field [" + fieldName + "] not found");
        }
        return idx;
    }

    @Override
    public String getTypeName() {
        String str = "STRUCT<";
        for (int i = 0; i < fieldNames.size(); i++) {
            str += fieldNames.get(i) + ":" + fieldTypes.get(i).getTypeName();
            if (i != fieldNames.size() - 1) {
                str += ",";
            }
        }
        str += ">";
        return str;
    }

    @Override
    public FieldType getType() {
        return FieldType.STRUCT;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof StructTypeInfo)) return false;
        StructTypeInfo that = (StructTypeInfo) o;
        return Objects.equals(fieldNames, that.fieldNames) && Objects.equals(fieldTypes, that.fieldTypes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldNames, fieldTypes);
    }
}

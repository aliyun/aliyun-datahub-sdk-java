package com.aliyun.datahub.client.impl.request;

import com.aliyun.datahub.client.impl.serializer.AppendFieldRequestSerializer;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.FieldType;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.List;

@JsonSerialize(using = AppendFieldRequestSerializer.class)
public class AppendFieldRequest extends BaseRequest {
    private String fieldName;
    private FieldType fieldType;
    private List<Field> fields;

    public AppendFieldRequest() {
        setAction("AppendField");
    }

    public String getFieldName() {
        return fieldName;
    }

    public AppendFieldRequest setFieldName(String fieldName) {
        this.fieldName = fieldName;
        return this;
    }

    public FieldType getFieldType() {
        return fieldType;
    }

    public AppendFieldRequest setFieldType(FieldType fieldType) {
        this.fieldType = fieldType;
        return this;
    }

    public List<Field> getFields() {
        return fields;
    }

    public AppendFieldRequest setFields(List<Field> fields) {
        this.fields = fields;
        return this;
    }
}

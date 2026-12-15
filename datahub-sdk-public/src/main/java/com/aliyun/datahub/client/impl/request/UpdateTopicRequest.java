package com.aliyun.datahub.client.impl.request;

import com.aliyun.datahub.client.impl.serializer.UpdateTopicRequestSerializer;
import com.aliyun.datahub.client.model.CompressType;
import com.aliyun.datahub.client.model.RecordSchema;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;

@JsonSerialize(using = UpdateTopicRequestSerializer.class)
public class UpdateTopicRequest {
    private int lifeCycle = -1;
    private String comment;
    private Boolean enableSchemaRegistry = null;
    private CompressType compressType = null;
    private RecordSchema recordSchema;

    public int getLifeCycle() {
        return lifeCycle;
    }

    public UpdateTopicRequest setLifeCycle(int lifeCycle) {
        this.lifeCycle = lifeCycle;
        return this;
    }

    public String getComment() {
        return comment;
    }

    public UpdateTopicRequest setComment(String comment) {
        this.comment = comment;
        return this;
    }

    public Boolean getEnableSchemaRegistry() {
        return enableSchemaRegistry;
    }

    public UpdateTopicRequest setEnableSchemaRegistry(Boolean enableSchemaRegistry) {
        this.enableSchemaRegistry = enableSchemaRegistry;
        return this;
    }

    public CompressType getCompressType() {
        return compressType;
    }

    public UpdateTopicRequest setCompressType(CompressType compressType) {
        this.compressType = compressType;
        return this;
    }

    public RecordSchema getRecordSchema() {
        return recordSchema;
    }

    public UpdateTopicRequest setRecordSchema(RecordSchema recordSchema) {
        this.recordSchema = recordSchema;
        return this;
    }
}

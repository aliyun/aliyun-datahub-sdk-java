package com.aliyun.datahub.client.impl.schemaregistry;

import com.aliyun.datahub.client.model.RecordSchema;

public interface SchemaRegistryClient {
    RecordSchema getSchema(String projectName, String topicName, int versionId);
    int getVersionId(String projectName, String topicName, RecordSchema schema);
}

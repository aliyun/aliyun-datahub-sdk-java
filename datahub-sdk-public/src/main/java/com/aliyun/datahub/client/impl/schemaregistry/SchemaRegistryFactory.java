package com.aliyun.datahub.client.impl.schemaregistry;

import com.aliyun.datahub.client.DatahubClient;

public abstract class SchemaRegistryFactory {
    public static final long SCHEMA_UPDATE_INTERVAL_MS = 30 * 60 * 1000L;

    public abstract SchemaRegistryClient getSchemaRegistry(String endpoint, String accountKey, long intervalMs, DatahubClient defaultClient);

}

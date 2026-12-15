package com.aliyun.datahub.client.impl.schemaregistry;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.http.TimeoutCache;

public class DefaultSchemaRegistryFactory extends SchemaRegistryFactory {
    private static final long EXPIRE_TIME_MS = 24 * 60 * 60 * 1000;
    private static final TimeoutCache<String, SchemaRegistryClient> SCHEMA_REGISTRY_MAP = new TimeoutCache<>(EXPIRE_TIME_MS);

    @Override
    public SchemaRegistryClient getSchemaRegistry(String endpoint, String accountKey, long intervalMs, DatahubClient defaultClient) {
        String itemKey = endpoint + ":" + accountKey + ":" + intervalMs;
        SchemaRegistryClient schemaRegistry = SCHEMA_REGISTRY_MAP.get(itemKey);
        if (schemaRegistry == null) {
            synchronized (DefaultSchemaRegistryFactory.class) {
                schemaRegistry = SCHEMA_REGISTRY_MAP.get(itemKey);
                if (schemaRegistry == null) {
                    schemaRegistry = new SchemaRegistryClientImpl(endpoint, accountKey, intervalMs, defaultClient);
                    SCHEMA_REGISTRY_MAP.put(itemKey, schemaRegistry);
                }
            }
        }

        return schemaRegistry;
    }
}

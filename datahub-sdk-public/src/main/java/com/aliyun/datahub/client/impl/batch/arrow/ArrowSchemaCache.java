package com.aliyun.datahub.client.impl.batch.arrow;

import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.impl.batch.BatchConstants;
import com.aliyun.datahub.client.model.RecordSchema;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class ArrowSchemaCache {
    private final static Logger LOGGER = LoggerFactory.getLogger(ArrowSchemaCache.class);
    private static Schema blobArrowSchema;
    private static LoadingCache<RecordSchema, Schema> schemaCache;

    static {
        try {
            blobArrowSchema = ArrowUtils.genArrowSchema(null);
            schemaCache = CacheBuilder.newBuilder()
                                  .expireAfterAccess(BatchConstants.SCHEMA_EXPIRE_TIMEOUT, TimeUnit.SECONDS)
                                  .initialCapacity(BatchConstants.INITIAL_CAPACITY)
                                  .maximumSize(BatchConstants.MAX_CAPACITY)
                                  .build(new CacheLoader<RecordSchema, Schema>() {
                                      @Override
                                      public Schema load(RecordSchema recordSchema) throws Exception {
                                          return ArrowUtils.genArrowSchema(recordSchema);
                                      }
                                  });
            LOGGER.info("Init arrow schema cache success");
        } catch (Exception e) {
            LOGGER.error("Init arrow schema cache failed", e);
        }
    }

    public static Schema getSchema(RecordSchema recordSchema) {
        try {
            return recordSchema != null ? schemaCache.get(recordSchema) : blobArrowSchema;
        } catch (ExecutionException e) {
            throw new DatahubClientException(e.getMessage());
        }
    }
}

package com.aliyun.datahub.client.impl.batch.arrow;

import com.aliyun.datahub.client.model.RecordSchema;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.pool2.KeyedPooledObjectFactory;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericKeyedObjectPool;
import org.apache.commons.pool2.impl.GenericKeyedObjectPoolConfig;

import java.util.Objects;

public class ArrowObjectCache {
    private static boolean enableCache = true;
    private static volatile GenericKeyedObjectPool<ArrowCacheKey, VectorSchemaRoot> pool;

    // 对于ApiProxy，需要关掉arrow对象的cache
    public static void setEnableCache(boolean enableCache) {
        ArrowObjectCache.enableCache = enableCache;
    }

    public static VectorSchemaRoot borrowArrowObject(ArrowCacheKey key) throws Exception {
        return borrowArrowObject(key, -1);
    }

    public static VectorSchemaRoot borrowArrowObject(ArrowCacheKey key, long borrowMaxWaitMillis) throws Exception {
        if (enableCache) {
            initPool();
            return pool.borrowObject(key, borrowMaxWaitMillis);
        } else {
            return createArrowObject(key);
        }
    }

    public static void returnArrowObject(ArrowCacheKey key, VectorSchemaRoot root) {
        if (enableCache) {
            for (FieldVector vector : root.getFieldVectors()) {
                vector.reset();
            }

            pool.returnObject(key, root);
        } else {
            releaseArrowObject(root);
        }
    }

    private static void initPool() {
        if (pool == null) {
            synchronized (ArrowObjectCache.class) {
                if (pool == null) {
                    GenericKeyedObjectPoolConfig<VectorSchemaRoot> config = new GenericKeyedObjectPoolConfig<VectorSchemaRoot>();
                    config.setMinIdlePerKey(0);
                    config.setMaxTotalPerKey(64);
                    ArrowObjectFactory factory = new ArrowObjectFactory();
                    pool = new GenericKeyedObjectPool<>(factory, config);
                }
            }
        }
    }

    private static VectorSchemaRoot createArrowObject(ArrowCacheKey key) {
        Schema arrowSchema = ArrowSchemaCache.getSchema(key.schema);
        return VectorSchemaRoot.create(arrowSchema, ArrowUtils.getBufferAllocator());
    }

    private static void releaseArrowObject(VectorSchemaRoot root) {
        root.close();
    }

    static class ArrowCacheKey {
        private final String projectName;
        private final String topicName;
        private final RecordSchema schema;

        public ArrowCacheKey(String projectName, String topicName, RecordSchema schema) {
            this.projectName = projectName;
            this.topicName = topicName;
            this.schema = schema;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ArrowCacheKey that = (ArrowCacheKey) o;
            return Objects.equals(projectName, that.projectName)
                           && Objects.equals(topicName, that.topicName)
                           && Objects.equals(schema, that.schema);
        }

        @Override
        public int hashCode() {
            return Objects.hash(projectName, topicName, schema);
        }
    }

    static class ArrowObjectFactory implements KeyedPooledObjectFactory<ArrowCacheKey, VectorSchemaRoot> {

        @Override
        public void activateObject(ArrowCacheKey arrowCacheKey, PooledObject<VectorSchemaRoot> pooledObject) throws Exception {
        }

        @Override
        public void destroyObject(ArrowCacheKey key, PooledObject<VectorSchemaRoot> p) {
            releaseArrowObject(p.getObject());
        }

        @Override
        public PooledObject<VectorSchemaRoot> makeObject(ArrowCacheKey arrowCacheKey) throws Exception {
            VectorSchemaRoot root = createArrowObject(arrowCacheKey);
            return new DefaultPooledObject<>(root);
        }

        @Override
        public void passivateObject(ArrowCacheKey arrowCacheKey, PooledObject<VectorSchemaRoot> pooledObject) throws Exception {
        }

        @Override
        public boolean validateObject(ArrowCacheKey arrowCacheKey, PooledObject<VectorSchemaRoot> pooledObject) {
            return true;
        }
    }
}

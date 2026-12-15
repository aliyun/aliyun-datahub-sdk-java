package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.exception.LimitExceededException;
import com.aliyun.datahub.client.model.BlobRecordData;
import com.aliyun.datahub.client.model.ListShardResult;
import com.aliyun.datahub.client.model.PutErrorEntry;
import com.aliyun.datahub.client.model.PutRecordsResult;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.ShardEntry;
import com.aliyun.datahub.client.model.ShardState;
import com.aliyun.datahub.client.model.TupleRecordData;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * 写数据示例：tuple/blob 写入、失败重试、四种路由方式。
 *
 * 数据读写推荐使用 client-library（High-Level SDK 的 Producer/Consumer），本示例仅演示 Low-Level API 用法。
 * @see <a href="https://help.aliyun.com/zh/datahub/developer-reference/sdk-overview">DataHub SDK 选型</a>
 */
public class WriteExample {
    private static final DatahubClient client = ExampleConfig.newClient();
    private static final int MAX_RETRY = 3;

    public static void writeTupleTopic() {
        // 以服务端 schema 为准，避免本地构造的 schema 与 topic 不一致
        RecordSchema schema = client.getTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getRecordSchema();
        for (String shardId : listActiveShards(ExampleConfig.TUPLE_TOPIC)) {
            List<RecordEntry> records = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                TupleRecordData data = new TupleRecordData(schema);
                data.setField("bigint_field", (long) i);
                // TIMESTAMP 单位是微秒，且必须传 Long
                data.setField("timestamp_field", System.currentTimeMillis() * 1000);
                data.setField("string_field", "hello world");
                data.setField("double_field", 3.14);
                data.setField("boolean_field", true);
                data.setField("decimal_field", new BigDecimal("3.14159265359"));

                RecordEntry entry = new RecordEntry();
                entry.setShardId(shardId);
                entry.addAttribute("key1", "value1");
                entry.setRecordData(data);
                records.add(entry);
            }
            putWithRetry(ExampleConfig.TUPLE_TOPIC, records);
        }
    }

    public static void writeBlobTopic() {
        for (String shardId : listActiveShards(ExampleConfig.BLOB_TOPIC)) {
            List<RecordEntry> records = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                RecordEntry entry = new RecordEntry();
                entry.setShardId(shardId);
                entry.addAttribute("key2", "value2");
                entry.setRecordData(new BlobRecordData(("testdata-" + i).getBytes(StandardCharsets.UTF_8)));
                records.add(entry);
            }
            putWithRetry(ExampleConfig.BLOB_TOPIC, records);
        }
    }

    /**
     * 四种写入路由方式，优先级：shardId &gt; hashKey &gt; partitionKey &gt; 随机。
     * putRecordsByShard 会忽略 record 上的路由设置，强制写入参数指定的 shard。
     */
    public static void writeByRouting() {
        List<RecordEntry> records = new ArrayList<>();

        // 1. 指定 shardId
        RecordEntry byShard = new RecordEntry();
        byShard.setShardId("0");
        byShard.setRecordData(new BlobRecordData("by shard".getBytes(StandardCharsets.UTF_8)));
        records.add(byShard);

        // 2. 指定 hashKey（128 bit MD5 值），按 shard 的 hash 范围路由
        RecordEntry byHash = new RecordEntry();
        byHash.setHashKey("7FFFFFFFFFFFFFFD7FFFFFFFFFFFFFFD");
        byHash.setRecordData(new BlobRecordData("by hash".getBytes(StandardCharsets.UTF_8)));
        records.add(byHash);

        // 3. 指定 partitionKey（任意字符串），按其 MD5 值路由
        RecordEntry byPartition = new RecordEntry();
        byPartition.setPartitionKey("testPartitionKey");
        byPartition.setRecordData(new BlobRecordData("by partition".getBytes(StandardCharsets.UTF_8)));
        records.add(byPartition);

        // 4. 都不指定，随机写入一个 active shard
        RecordEntry random = new RecordEntry();
        random.setRecordData(new BlobRecordData("random".getBytes(StandardCharsets.UTF_8)));
        records.add(random);

        putWithRetry(ExampleConfig.BLOB_TOPIC, records);
    }

    private static List<String> listActiveShards(String topic) {
        List<String> shardIds = new ArrayList<>();
        ListShardResult result = client.listShard(ExampleConfig.PROJECT, topic);
        for (ShardEntry entry : result.getShards()) {
            if (entry.getState() == ShardState.ACTIVE) {
                shardIds.add(entry.getShardId());
            }
        }
        return shardIds;
    }

    private static void putWithRetry(String topic, List<RecordEntry> records) {
        for (int retry = 0; retry < MAX_RETRY; retry++) {
            try {
                // 也可使用 putRecordsByShard(project, topic, shardId, records)：失败直接抛异常，无需检查部分失败
                PutRecordsResult result = client.putRecords(ExampleConfig.PROJECT, topic, records);
                // putRecords 允许部分失败，必须检查失败条数并按需重写失败记录
                System.out.println("failed record count: " + result.getFailedRecordCount());
                for (PutErrorEntry error : result.getPutErrorEntries()) {
                    System.out.println(error.getIndex() + "\t" + error.getErrorcode() + "\t" + error.getMessage());
                }
                return;
            } catch (LimitExceededException e) {
                // 限流，退避后重试；其他异常（参数/AK/资源不存在等）直接抛出，重试无意义
                System.err.println("limit exceeded, retry " + (retry + 1) + ": " + e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
        System.err.println("put records failed after " + MAX_RETRY + " retries");
    }

    public static void main(String[] args) {
        writeTupleTopic();
//        writeBlobTopic();
//        writeByRouting();
    }
}

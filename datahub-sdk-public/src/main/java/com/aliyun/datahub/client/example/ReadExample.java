package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.exception.LimitExceededException;
import com.aliyun.datahub.client.exception.SeekOutOfRangeException;
import com.aliyun.datahub.client.exception.ShardSealedException;
import com.aliyun.datahub.client.exception.SubscriptionOfflineException;
import com.aliyun.datahub.client.exception.SubscriptionOffsetResetException;
import com.aliyun.datahub.client.exception.SubscriptionSessionInvalidException;
import com.aliyun.datahub.client.model.BlobRecordData;
import com.aliyun.datahub.client.model.CursorType;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.GetRecordsResult;
import com.aliyun.datahub.client.model.ListShardResult;
import com.aliyun.datahub.client.model.OpenSubscriptionSessionResult;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.ShardEntry;
import com.aliyun.datahub.client.model.SubscriptionOffset;
import com.aliyun.datahub.client.model.TupleRecordData;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 读数据示例：四种 cursor 的获取方式、按 shard 多线程持续消费、基于订阅的点位消费。
 *
 * 数据读写推荐使用 client-library（High-Level SDK 的 Producer/Consumer），本示例仅演示 Low-Level API 用法。
 * @see <a href="https://help.aliyun.com/zh/datahub/developer-reference/sdk-overview">DataHub SDK 选型</a>
 */
public class ReadExample {
    private static final DatahubClient client = ExampleConfig.newClient();

    public static void getCursorDemo() {
        String shardId = "0";

        // OLDEST：生命周期内最早的有效数据位置
        String oldest = client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, CursorType.OLDEST).getCursor();

        // LATEST：最新位置（下一条待写数据的位置）
        long nextSequence = client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, CursorType.LATEST).getSequence();

        // SEQUENCE：按 sequence 定位。最后十条数据从 nextSequence-10 开始（nextSequence 是下一条待写位置）
        String lastTen = client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId,
                CursorType.SEQUENCE, Math.max(0, nextSequence - 10)).getCursor();

        // SYSTEM_TIME：按时间戳（毫秒）定位，返回该时刻之后的第一条数据位置
        long timestamp = System.currentTimeMillis() - 3600_000L;
        String byTime = client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, CursorType.SYSTEM_TIME, timestamp).getCursor();

        System.out.println("oldest=" + oldest + ", lastTen=" + lastTen + ", byTime=" + byTime);
    }

    /**
     * 直接消费：每个 shard 一个线程持续消费，不维护点位。schema 传 null 表示按 blob topic 读取。
     */
    public static void consume(String topic, RecordSchema schema) throws InterruptedException {
        ListShardResult listShardResult = client.listShard(ExampleConfig.PROJECT, topic);
        List<Thread> threads = new ArrayList<>();
        for (ShardEntry entry : listShardResult.getShards()) {
            Thread thread = new ConsumerThread(topic, entry.getShardId(), schema);
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads) {
            thread.join();
        }
    }

    /**
     * 点位消费（tuple topic）：基于订阅消费数据并周期性提交点位。
     * 消费后不提交点位会重复消费；提交点位需要 openSubscriptionSession 返回的 sessionId/versionId。
     */
    public static void consumeWithOffset() throws InterruptedException {
        RecordSchema schema = client.getTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getRecordSchema();
        List<String> shardIds = new ArrayList<>();
        for (ShardEntry entry : client.listShard(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getShards()) {
            shardIds.add(entry.getShardId());
        }

        // 打开订阅会话，拿到各 shard 的点位（含 sessionId/versionId）
        OpenSubscriptionSessionResult session = client.openSubscriptionSession(
                ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, ExampleConfig.SUB_ID, shardIds);

        List<Thread> threads = new ArrayList<>();
        for (String shardId : shardIds) {
            Thread thread = new OffsetConsumerThread(shardId, schema, session.getOffsets().get(shardId));
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads) {
            thread.join();
        }
    }

    /**
     * 重置点位到指定时间。重置后消费端会收到 SubscriptionOffsetResetException，需重新获取点位。
     */
    public static void resetOffset(long timestampMillis) {
        SubscriptionOffset offset = new SubscriptionOffset();
        offset.setTimestamp(timestampMillis);
        Map<String, SubscriptionOffset> offsets = new HashMap<>();
        for (ShardEntry entry : client.listShard(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getShards()) {
            offsets.put(entry.getShardId(), offset);
        }
        client.resetSubscriptionOffset(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, ExampleConfig.SUB_ID, offsets);
        System.out.println("reset subscription offset successful");
    }

    private static void printRecord(String shardId, RecordSchema schema, RecordEntry entry) {
        StringBuilder sb = new StringBuilder(shardId);
        if (schema != null) {
            TupleRecordData data = (TupleRecordData) entry.getRecordData();
            for (Field field : schema.getFields()) {
                sb.append("\t").append(field.getName()).append(":").append(data.getField(field.getName()));
            }
        } else {
            BlobRecordData data = (BlobRecordData) entry.getRecordData();
            sb.append("\t").append(new String(data.getData(), StandardCharsets.UTF_8));
        }
        System.out.println(sb);
    }

    private static class ConsumerThread extends Thread {
        private final String topic;
        private final String shardId;
        private final RecordSchema schema;

        ConsumerThread(String topic, String shardId, RecordSchema schema) {
            this.topic = topic;
            this.shardId = shardId;
            this.schema = schema;
        }

        @Override
        public void run() {
            String cursor = client.getCursor(ExampleConfig.PROJECT, topic, shardId, CursorType.OLDEST).getCursor();
            int retry = 0;
            while (retry < 3) {
                try {
                    GetRecordsResult result = schema != null
                            ? client.getRecords(ExampleConfig.PROJECT, topic, shardId, schema, cursor, 1000)
                            : client.getRecords(ExampleConfig.PROJECT, topic, shardId, cursor, 1000);
                    if (result.getRecordCount() <= 0) {
                        Thread.sleep(5000);
                        continue;
                    }
                    for (RecordEntry entry : result.getRecords()) {
                        printRecord(shardId, schema, entry);
                    }
                    // 连续读取无需重新 getCursor，直接使用返回的 nextCursor
                    cursor = result.getNextCursor();
                    retry = 0;
                } catch (ShardSealedException e) {
                    // shard 已 CLOSED 且数据读完，通常发生了分裂/合并。
                    // 生产环境应重新 listShard，为新 shard 启动消费线程（见 ShardExample）
                    System.out.println("shard " + shardId + " sealed, all data consumed");
                    return;
                } catch (LimitExceededException e) {
                    retry++;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            System.err.println("shard " + shardId + " consume failed after retries");
        }
    }

    private static class OffsetConsumerThread extends Thread {
        private final String shardId;
        private final RecordSchema schema;
        private final SubscriptionOffset offset;
        private String cursor;

        OffsetConsumerThread(String shardId, RecordSchema schema, SubscriptionOffset offset) {
            this.shardId = shardId;
            this.schema = schema;
            this.offset = offset;
            this.cursor = seekCursor(offset);
        }

        @Override
        public void run() {
            long consumed = 0;
            // 每消费 2000 条提交一次点位
            int commitNum = 2000;
            int retry = 0;
            while (retry < 3) {
                try {
                    GetRecordsResult result = client.getRecords(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                            shardId, schema, cursor, 1000);
                    if (result.getRecordCount() <= 0) {
                        Thread.sleep(5000);
                        continue;
                    }
                    for (RecordEntry entry : result.getRecords()) {
                        printRecord(shardId, schema, entry);

                        if (++consumed % commitNum == 0) {
                            offset.setSequence(entry.getSequence());
                            offset.setTimestamp(entry.getSystemTime());
                            client.commitSubscriptionOffset(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                                    ExampleConfig.SUB_ID, Collections.singletonMap(shardId, offset));
                            System.out.println("commit offset successful, sequence: " + entry.getSequence());
                        }
                    }
                    cursor = result.getNextCursor();
                    retry = 0;
                } catch (SubscriptionOffsetResetException e) {
                    // 点位被重置：重新获取版本信息，并从重置后的点位重新定位
                    SubscriptionOffset reset = client.getSubscriptionOffset(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                            ExampleConfig.SUB_ID, Collections.singletonList(shardId)).getOffsets().get(shardId);
                    offset.setVersionId(reset.getVersionId());
                    cursor = seekCursor(reset);
                } catch (SubscriptionOfflineException | SubscriptionSessionInvalidException e) {
                    // 订阅下线，或会话被其他客户端抢占，退出消费
                    System.err.println("subscription offline or session invalid, stop consume: " + e.getMessage());
                    return;
                } catch (LimitExceededException e) {
                    retry++;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            System.err.println("shard " + shardId + " consume failed after retries");
        }

        /**
         * 从点位定位 cursor：未消费（sequence<0）从 OLDEST 开始；
         * 否则从已消费 sequence 的下一条开始，数据已过期则回退到 OLDEST。
         */
        private String seekCursor(SubscriptionOffset offset) {
            if (offset.getSequence() < 0) {
                return client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, CursorType.OLDEST).getCursor();
            }
            try {
                return client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId,
                        CursorType.SEQUENCE, offset.getSequence() + 1).getCursor();
            } catch (SeekOutOfRangeException e) {
                return client.getCursor(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, CursorType.OLDEST).getCursor();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        getCursorDemo();
        RecordSchema schema = client.getTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getRecordSchema();
        consume(ExampleConfig.TUPLE_TOPIC, schema);
//        consume(ExampleConfig.BLOB_TOPIC, null);
//        consumeWithOffset();
        // 重置点位到一小时前（会中断正在进行的消费，按需放开）
//        resetOffset(System.currentTimeMillis() - 3600_000L);
    }
}

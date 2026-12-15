package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.exception.DatahubClientException;
import com.aliyun.datahub.client.model.CursorType;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.FieldType;
import com.aliyun.datahub.client.model.GetRecordsResult;
import com.aliyun.datahub.client.model.RecordEntry;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.RecordType;
import com.aliyun.datahub.client.model.TupleRecordData;

import java.util.ArrayList;
import java.util.List;

/**
 * 快速开始：与 README 一致的最小闭环。
 * 创建 project 和 topic -&gt; 写入 -&gt; 读取 -&gt; 清理，使用独立的演示资源，可安全重复运行。
 *
 * 数据读写推荐使用 client-library（High-Level SDK 的 Producer/Consumer），本示例仅演示 Low-Level API 用法。
 * @see <a href="https://help.aliyun.com/zh/datahub/developer-reference/sdk-overview">DataHub SDK 选型</a>
 */
public class QuickStartExample {
    private static final String DEMO_PROJECT = "sdk_demo_project";
    private static final String DEMO_TOPIC = "sdk_demo_tuple_topic";

    public static void main(String[] args) {
        DatahubClient client = ExampleConfig.newClient();
        boolean projectCreated = false;
        boolean topicCreated = false;
        try {
            // 1. 创建 project 和 tuple topic（同名资源已存在会抛 ResourceAlreadyExistException，示例不会动已有资源）
            client.createProject(DEMO_PROJECT, "created by sdk quick start example");
            projectCreated = true;

            RecordSchema schema = new RecordSchema();
            schema.addField(new Field("field1", FieldType.STRING));
            schema.addField(new Field("field2", FieldType.BIGINT));
            client.createTopic(DEMO_PROJECT, DEMO_TOPIC, 1, ExampleConfig.LIFE_CYCLE,
                    RecordType.TUPLE, schema, "created by sdk quick start example");
            topicCreated = true;
            client.waitForShardReady(DEMO_PROJECT, DEMO_TOPIC);

            // 2. 向 shard 0 写入 10 条记录
            List<RecordEntry> records = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                TupleRecordData data = new TupleRecordData(schema);
                data.setField("field1", "value-" + i);
                data.setField("field2", (long) i);

                RecordEntry entry = new RecordEntry();
                entry.addAttribute("key1", "value1");
                entry.setRecordData(data);
                records.add(entry);
            }
            client.putRecordsByShard(DEMO_PROJECT, DEMO_TOPIC, "0", records);

            // 3. 从最早的有效数据开始读取
            String cursor = client.getCursor(DEMO_PROJECT, DEMO_TOPIC, "0", CursorType.OLDEST).getCursor();
            GetRecordsResult result = client.getRecords(DEMO_PROJECT, DEMO_TOPIC, "0", schema, cursor, 100);
            for (RecordEntry entry : result.getRecords()) {
                TupleRecordData data = (TupleRecordData) entry.getRecordData();
                System.out.println("field1=" + data.getField("field1") + ", field2=" + data.getField("field2"));
            }
            System.out.println("read count: " + result.getRecordCount());
        } finally {
            // 4. 只清理本次创建的资源
            if (topicCreated) {
                try {
                    client.deleteTopic(DEMO_PROJECT, DEMO_TOPIC);
                } catch (DatahubClientException e) {
                    System.err.println("delete demo topic failed: " + e.getMessage());
                }
            }
            if (projectCreated) {
                try {
                    client.deleteProject(DEMO_PROJECT);
                } catch (DatahubClientException e) {
                    System.err.println("delete demo project failed: " + e.getMessage());
                }
            }
        }
    }
}

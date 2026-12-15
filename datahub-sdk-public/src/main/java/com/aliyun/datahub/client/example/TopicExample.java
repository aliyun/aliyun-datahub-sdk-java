package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.exception.ResourceAlreadyExistException;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.FieldType;
import com.aliyun.datahub.client.model.GetMeterInfoResult;
import com.aliyun.datahub.client.model.GetTopicResult;
import com.aliyun.datahub.client.model.ListTopicResult;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.RecordType;

/**
 * Topic 管理示例：创建 tuple/blob topic、查询、列表、更新、追加列、计量信息、删除。
 */
public class TopicExample {
    private static final DatahubClient client = ExampleConfig.newClient();

    public static RecordSchema demoSchema() {
        RecordSchema schema = new RecordSchema();
        schema.addField(new Field("bigint_field", FieldType.BIGINT));
        schema.addField(new Field("timestamp_field", FieldType.TIMESTAMP));
        schema.addField(new Field("string_field", FieldType.STRING));
        schema.addField(new Field("double_field", FieldType.DOUBLE));
        schema.addField(new Field("boolean_field", FieldType.BOOLEAN));
        schema.addField(new Field("decimal_field", FieldType.DECIMAL));
        return schema;
    }

    public static void createTupleTopic() {
        try {
            client.createTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                    ExampleConfig.SHARD_COUNT, ExampleConfig.LIFE_CYCLE,
                    RecordType.TUPLE, demoSchema(), "tuple topic comment");
            System.out.println("create tuple topic successful");
        } catch (ResourceAlreadyExistException e) {
            System.out.println("topic already exists, please check if its schema is consistent");
        }
    }

    public static void createBlobTopic() {
        try {
            client.createTopic(ExampleConfig.PROJECT, ExampleConfig.BLOB_TOPIC,
                    ExampleConfig.SHARD_COUNT, ExampleConfig.LIFE_CYCLE,
                    RecordType.BLOB, "blob topic comment");
            System.out.println("create blob topic successful");
        } catch (ResourceAlreadyExistException e) {
            System.out.println("topic already exists");
        }
    }

    public static void getTopic() {
        GetTopicResult result = client.getTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
        System.out.println(result.getShardCount() + "\t" + result.getLifeCycle() + "\t"
                + result.getRecordType() + "\t" + result.getComment());
        System.out.println(result.getRecordSchema());
    }

    public static void listTopic() {
        ListTopicResult result = client.listTopic(ExampleConfig.PROJECT);
        for (String name : result.getTopicNames()) {
            System.out.println(name);
        }
    }

    public static void updateTopic() {
        client.updateTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, "new topic comment");
        System.out.println("update topic successful");
    }

    public static void appendField() {
        // 追加的列必须允许为 null，否则历史数据无法满足非空约束
        client.appendField(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                new Field("new_field", FieldType.STRING, true));
        System.out.println("append field successful");
    }

    public static void getMeterInfo() {
        GetMeterInfoResult result = client.getMeterInfo(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, "0");
        System.out.println("activeTime: " + result.getActiveTime() + ", storage: " + result.getStorage());
    }

    public static void deleteTopic() {
        client.deleteTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
        System.out.println("delete topic successful");
    }

    public static void main(String[] args) {
        createTupleTopic();
        createBlobTopic();
        getTopic();
        listTopic();
//        updateTopic();
//        appendField();
//        getMeterInfo();
//        deleteTopic();
    }
}

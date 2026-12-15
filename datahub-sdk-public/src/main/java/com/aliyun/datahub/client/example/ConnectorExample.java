package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.model.ConnectorOffset;
import com.aliyun.datahub.client.model.ConnectorShardStatusEntry;
import com.aliyun.datahub.client.model.ConnectorState;
import com.aliyun.datahub.client.model.ConnectorType;
import com.aliyun.datahub.client.model.CreateConnectorResult;
import com.aliyun.datahub.client.model.Field;
import com.aliyun.datahub.client.model.GetConnectorResult;
import com.aliyun.datahub.client.model.GetConnectorShardStatusResult;
import com.aliyun.datahub.client.model.ListConnectorResult;
import com.aliyun.datahub.client.model.RecordSchema;
import com.aliyun.datahub.client.model.SinkOdpsConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Connector 示例：以同步到 MaxCompute(ODPS) 为例，其他 Sink 类型用法类似。
 * 前提：ODPS 表已存在，且列与 topic schema 中导入的列对应。
 */
public class ConnectorExample {
    private static final DatahubClient client = ExampleConfig.newClient();
    private static String connectorId;

    public static void createConnector() {
        SinkOdpsConfig config = new SinkOdpsConfig();
        config.setEndpoint(ExampleConfig.ODPS_ENDPOINT);
        config.setProject(ExampleConfig.ODPS_PROJECT);
        config.setTable(ExampleConfig.ODPS_TABLE);
        config.setAccessId(ExampleConfig.ACCESS_ID);
        config.setAccessKey(ExampleConfig.ACCESS_KEY);
        // 按系统时间分区，分区时间窗口 15 分钟
        config.setPartitionMode(SinkOdpsConfig.PartitionMode.SYSTEM_TIME);
        config.setTimeRange(15);
        SinkOdpsConfig.PartitionConfig partitionConfig = new SinkOdpsConfig.PartitionConfig();
        partitionConfig.addConfig("ds", "%Y%m%d");
        partitionConfig.addConfig("hh", "%H");
        partitionConfig.addConfig("mm", "%M");
        config.setPartitionConfig(partitionConfig);

        // 导入列必须存在于 topic schema 和 ODPS 表中，这里导入全部列
        RecordSchema schema = client.getTopic(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC).getRecordSchema();
        List<String> columnFields = new ArrayList<>();
        for (Field field : schema.getFields()) {
            columnFields.add(field.getName());
        }
        CreateConnectorResult result = client.createConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC,
                ConnectorType.SINK_ODPS, columnFields, config);
        connectorId = result.getConnectorId();
        System.out.println("create connector successful, connectorId: " + connectorId);
    }

    public static void getConnector() {
        GetConnectorResult result = client.getConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId);
        System.out.println(result.getState() + "\t" + result.getSubId() + "\t" + result.getColumnFields());
    }

    public static void listConnector() {
        ListConnectorResult result = client.listConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
        for (String name : result.getConnectorNames()) {
            System.out.println(name);
        }
    }

    public static void getConnectorShardStatus() {
        GetConnectorShardStatusResult result = client.getConnectorShardStatus(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId);
        for (Map.Entry<String, ConnectorShardStatusEntry> entry : result.getStatusEntryMap().entrySet()) {
            ConnectorShardStatusEntry status = entry.getValue();
            System.out.println(entry.getKey() + "\t" + status.getState() + "\t"
                    + status.getCurrSequence() + "\t" + status.getDiscardCount() + "\t" + status.getUpdateTime());
        }
        // 也可查询单个 shard：client.getConnectorShardStatus(project, topic, connectorId, shardId)
    }

    public static void getConnectorDoneTime() {
        // 仅 ODPS connector 支持，USER_DEFINE 分区模式不支持
        System.out.println("doneTime: " + client.getConnectorDoneTime(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId).getDoneTime());
    }

    public static void updateConnector() {
        SinkOdpsConfig config = (SinkOdpsConfig) client.getConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId).getConfig();
        config.setTimeRange(60);
        client.updateConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId, config);
        System.out.println("update connector successful");
    }

    public static void updateConnectorState(ConnectorState state) {
        client.updateConnectorState(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId, state);
        System.out.println("update connector state to " + state);
    }

    public static void updateConnectorOffset(String shardId, long sequence, long timestamp) {
        // 更新点位前必须先停止 connector
        updateConnectorState(ConnectorState.STOPPED);
        ConnectorOffset offset = new ConnectorOffset();
        offset.setSequence(sequence);
        offset.setTimestamp(timestamp);
        client.updateConnectorOffset(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId, shardId, offset);
        updateConnectorState(ConnectorState.RUNNING);
        System.out.println("update connector offset successful");
    }

    public static void reloadConnector() {
        client.reloadConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId);
        // 也可只 reload 单个 shard：client.reloadConnector(project, topic, connectorId, shardId)
        System.out.println("reload connector successful");
    }

    public static void appendConnectorField(String field) {
        // 要求 topic schema 和 ODPS 表中都存在该列
        client.appendConnectorField(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId, field);
        System.out.println("append connector field successful");
    }

    public static void deleteConnector() {
        client.deleteConnector(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, connectorId);
        System.out.println("delete connector successful");
    }

    public static void main(String[] args) {
        createConnector();
        getConnector();
        listConnector();
        getConnectorShardStatus();
//        getConnectorDoneTime();
//        updateConnector();
//        updateConnectorState(ConnectorState.STOPPED);
//        updateConnectorOffset("0", 10, System.currentTimeMillis());
//        reloadConnector();
//        appendConnectorField("new_field");
//        deleteConnector();
    }
}

package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.model.ListShardResult;
import com.aliyun.datahub.client.model.MergeShardResult;
import com.aliyun.datahub.client.model.ShardEntry;
import com.aliyun.datahub.client.model.SplitShardResult;

/**
 * Shard 操作示例：列表、分裂、合并。
 * 分裂/合并会改变 shard 拓扑：原 shard 变为 CLOSED（只读），新 shard 承接读写。
 */
public class ShardExample {
    private static final DatahubClient client = ExampleConfig.newClient();

    public static void listShard() {
        ListShardResult result = client.listShard(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
        for (ShardEntry entry : result.getShards()) {
            // leftShardId/rightShardId 用于判断 shard 相邻关系，合并时必须相邻
            System.out.println(entry.getShardId() + "\t" + entry.getState() + "\t"
                    + entry.getLeftShardId() + "\t" + entry.getRightShardId());
        }
    }

    public static void splitShard(String shardId) {
        SplitShardResult result = client.splitShard(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId);
        for (ShardEntry entry : result.getNewShards()) {
            System.out.println("new shard: " + entry.getShardId());
        }
        // 等待新 shard 就绪后再读写
        client.waitForShardReady(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
    }

    public static void mergeShard(String shardId, String adjacentShardId) {
        // adjacentShardId 必须与 shardId 相邻，相邻关系见 listShard 返回的 left/rightShardId
        MergeShardResult result = client.mergeShard(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, shardId, adjacentShardId);
        System.out.println("merged shard: " + result.getShardId());
        client.waitForShardReady(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC);
    }

    public static void main(String[] args) {
        listShard();
        // 分裂合并会改变 shard 拓扑，按需放开
//        splitShard("0");
//        mergeShard("1", "2");
    }
}

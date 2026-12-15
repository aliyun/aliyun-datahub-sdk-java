package com.aliyun.datahub.client.example;

import com.aliyun.datahub.client.DatahubClient;
import com.aliyun.datahub.client.model.CreateSubscriptionResult;
import com.aliyun.datahub.client.model.GetSubscriptionResult;
import com.aliyun.datahub.client.model.ListSubscriptionResult;
import com.aliyun.datahub.client.model.SubscriptionEntry;
import com.aliyun.datahub.client.model.SubscriptionState;

/**
 * 订阅管理示例：创建、查询、列表、更新、上下线、删除。
 * 基于订阅的点位消费见 ReadExample 的 consumeWithOffset。
 */
public class SubscriptionExample {
    private static final DatahubClient client = ExampleConfig.newClient();

    public static String createSubscription() {
        CreateSubscriptionResult result = client.createSubscription(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, "subscription comment");
        System.out.println("create subscription successful, subId: " + result.getSubId());
        return result.getSubId();
    }

    public static void getSubscription(String subId) {
        GetSubscriptionResult result = client.getSubscription(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, subId);
        System.out.println(result.getSubId() + "\t" + result.getState() + "\t" + result.getType() + "\t" + result.getComment());
    }

    public static void listSubscription() {
        // pageNum 从 1 开始，pageSize 为每页条数
        ListSubscriptionResult result = client.listSubscription(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, 1, 10);
        System.out.println("total: " + result.getTotalCount());
        for (SubscriptionEntry entry : result.getSubscriptions()) {
            System.out.println(entry.getSubId() + "\t" + entry.getState() + "\t" + entry.getType() + "\t" + entry.getComment());
        }
    }

    public static void updateSubscription(String subId) {
        client.updateSubscription(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, subId, "new subscription comment");
        System.out.println("update subscription successful");
    }

    public static void updateSubscriptionState(String subId, SubscriptionState state) {
        client.updateSubscriptionState(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, subId, state);
        System.out.println("update subscription state to " + state);
    }

    public static void deleteSubscription(String subId) {
        client.deleteSubscription(ExampleConfig.PROJECT, ExampleConfig.TUPLE_TOPIC, subId);
        System.out.println("delete subscription successful");
    }

    public static void main(String[] args) {
        String subId = createSubscription();
        getSubscription(subId);
        listSubscription();
        updateSubscription(subId);
        updateSubscriptionState(subId, SubscriptionState.OFFLINE);
        updateSubscriptionState(subId, SubscriptionState.ONLINE);
        // 示例删除自己创建的订阅；如需保留订阅供点位消费示例使用，请注释掉并把 subId 填入 ExampleConfig.SUB_ID
        deleteSubscription(subId);
    }
}

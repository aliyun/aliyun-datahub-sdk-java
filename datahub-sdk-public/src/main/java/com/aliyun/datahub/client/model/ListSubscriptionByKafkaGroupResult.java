package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ListSubscriptionByKafkaGroupResult extends BaseResult {

    @JsonProperty("Subscriptions")
    private List<SubscriptionEntry> subscriptions;

    public List<SubscriptionEntry> getSubscriptions() {
        return subscriptions;
    }

    public ListSubscriptionByKafkaGroupResult setSubscriptions(List<SubscriptionEntry> subscriptions) {
        this.subscriptions = subscriptions;
        return this;
    }
}

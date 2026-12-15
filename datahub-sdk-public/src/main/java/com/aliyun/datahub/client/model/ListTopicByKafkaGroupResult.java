package com.aliyun.datahub.client.model;

import java.util.List;

public class ListTopicByKafkaGroupResult extends BaseResult {
    private List<String> topicNames;

    public List<String> getTopicNames() {
        return topicNames;
    }

    public ListTopicByKafkaGroupResult setTopicNames(List<String> topicNames) {
        this.topicNames = topicNames;
        return this;
    }
}

package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ListKafkaGroupResult extends BaseResult {

    @JsonProperty("GroupNames")
    private List<String> groups;

    public List<String> getGroups() {
        return groups;
    }

    public ListKafkaGroupResult setGroups(List<String> groups) {
        this.groups = groups;
        return this;
    }
}

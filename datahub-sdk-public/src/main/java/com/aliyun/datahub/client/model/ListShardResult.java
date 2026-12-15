package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ListShardResult extends BaseResult {
    @JsonProperty("Shards")
    List<ShardEntry> shards;

    @JsonProperty("Protocol")
    private String protocol = "http1.1";

    @JsonProperty("Interval")
    private Long intervalMs;

    public List<ShardEntry> getShards() {
        return shards;
    }

    public void setShards(List<ShardEntry> shards) {
        this.shards = shards;
    }

    public String getProtocol() {
        return protocol;
    }

    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }

    public Long getIntervalMs() {
        return intervalMs;
    }

    public void setIntervalMs(Long intervalMs) {
        this.intervalMs = intervalMs;
    }
}

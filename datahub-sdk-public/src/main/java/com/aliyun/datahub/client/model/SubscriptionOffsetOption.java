package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class SubscriptionOffsetOption extends SubscriptionOffset {
    @JsonProperty("ClientInfo")
    private String clientInfo;
    @JsonProperty("UpdateTime")
    private long updateTime;

    public String getClientInfo() {
        return clientInfo;
    }

    public void setClientInfo(String clientInfo) {
        this.clientInfo = clientInfo;
    }

    public long getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(long updateTime) {
        this.updateTime = updateTime;
    }

}

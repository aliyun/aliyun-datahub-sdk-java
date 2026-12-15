package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

public class GetSubscriptionOffsetResult extends BaseResult {
    @JsonProperty("Offsets")
    private Map<String, SubscriptionOffsetOption> offsets;

    public Map<String, SubscriptionOffsetOption> getOffsets() {
        return offsets;
    }

    public void setOffsets(Map<String, SubscriptionOffsetOption> offsets) {
        this.offsets = offsets;
    }
}

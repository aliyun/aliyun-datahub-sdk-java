package com.aliyun.datahub.client.model;

import com.fasterxml.jackson.annotation.JsonValue;

public enum SubscriptionRouterPriority {
    SUB_MASTER_PRIOR,
    SUB_SLAVE_PRIOR;

    @JsonValue
    public int getValue() {
        return ordinal();
    }
}
